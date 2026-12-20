#
# This file is part of the CernVM File System
# This script takes care of creating, removing, and maintaining repositories
# on a Stratum 0/1 server
#
# Implementation of the "cvmfs_server config-object" command

# This file depends on functions implemented in the following files:
# - cvmfs_server_util.sh
# - cvmfs_server_common.sh


_config_object_set_option() {
  local name=$1
  local value=$2
  local server_conf="/etc/cvmfs/repositories.d/${name}/server.conf"
  # Write false explicitly: load_repo_config sources server.conf on top of the
  # current environment, so a removed line would keep the old value
  sed -i -e '/^CVMFS_GENERATE_CONFIG_OBJECT=/d' $server_conf || return 1
  echo "CVMFS_GENERATE_CONFIG_OBJECT=$value" >> $server_conf
}


_config_object_cleanup() {
  local pub_lock=$1
  local tmp_file_manifest=$2
  rm -f $tmp_file_manifest
  release_lock $pub_lock
}


cvmfs_server_config_object() {
  local name
  local new_value=

  OPTIND=1
  while getopts "ed" option; do
    case $option in
      e)
        new_value=true
      ;;
      d)
        new_value=false
      ;;
      ?)
        shift $(($OPTIND-2))
        usage "Command config-object: Unrecognized option: $1"
      ;;
    esac
  done
  shift $(($OPTIND-1))

  check_parameter_count_with_guessing $#
  name=$(get_or_guess_repository_name $@)

  check_repository_existence $name || die "The repository $name does not exist"
  load_repo_config $name
  is_stratum0 $name                || die "This is not a stratum 0 repository"
  if [ x"$(get_upstream_type $CVMFS_UPSTREAM_STORAGE)" = xgw ]; then
    die "The gateway builds the config object of $name: set CVMFS_GENERATE_CONFIG_OBJECT=true in its server.conf on the gateway"
  fi
  if [ x"$new_value" != x"" ]; then
    is_root || die "Only root can change the configuration of $name"
    _config_object_set_option $name $new_value \
      || die "Failed to update the configuration of $name"
    load_repo_config $name
  else
    is_owner_or_root $name \
      || die "Permission denied: Repository $name is owned by $CVMFS_USER"
    [ x"$CVMFS_GENERATE_CONFIG_OBJECT" = x"true" ] \
      || die "The config object is not enabled for $name (use -e)"
  fi

  # Signing here could overwrite a manifest that the receiver commits at the
  # same time; the receiver reads the option anew for every commit.
  if grep -qs "\"$name\"" /etc/cvmfs/gateway/repo.json; then
    echo "$name is served by the gateway on this host; the change takes" \
         "effect with the next publish through the gateway"
    return 0
  fi

  local pub_lock="${CVMFS_SPOOL_DIR}/is_publishing"
  acquire_lock "$pub_lock" || die "Repository $name is currently publishing"
  local tmp_file_manifest
  tmp_file_manifest=$(mktemp)
  trap "_config_object_cleanup $pub_lock $tmp_file_manifest" EXIT HUP INT TERM
  # Write before chown: with fs.protected_regular, root cannot open another
  # user's file in /tmp for writing
  get_repo_info -R > $tmp_file_manifest \
    || die "Failed getting repository manifest for $name"
  chown $CVMFS_USER $tmp_file_manifest \
    || die "Cannot change ownership of temporary files"
  echo -n "Signing the manifest of $name... "
  sign_manifest $name $tmp_file_manifest || die "fail"
  echo "done"
}
