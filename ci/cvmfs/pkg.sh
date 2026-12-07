#!/bin/sh

#
# This script builds the Mac OS X package of CernVM-FS.
#

set -e

SCRIPT_LOCATION=$(cd "$(dirname "$0")"; pwd)
. ${SCRIPT_LOCATION}/../common.sh

if [ $# -lt 2 ]; then
  echo "Usage: $0 <CernVM-FS source directory> <build result location> [<nightly build number>]"
  echo "This script builds CernVM-FS OS X package"
  exit 1
fi

CVMFS_SOURCE_LOCATION="$1"
CVMFS_RESULT_LOCATION="$2"
CVMFS_NIGHTLY_BUILD_NUMBER="${3-0}"

# this uniquely identifies a package in OSX for example to distinguish between
# fresh installations and updates. Keep that consistent!
# Note: It has changed with the transition from PackageMaker to pkgbuild and the
#       preinstall script takes care of checking for outdated versions.
#       Previously it was ch.cern.cvmfs.CVMFS_Package.pkg
CVMFS_CORE_PKG_IDENTIFIER="ch.cern.cvmfs.pkg.Core"
CVMFS_PKG_IDENTIFIER="ch.cern.cvmfs.pkg"
CVMFS_INSTALL_PREFIX="/usr/local"

pkg_basedir=${CVMFS_SOURCE_LOCATION}/packaging/mac
pkg_install_dir=${CVMFS_RESULT_LOCATION}/pkg_install
pkg_resource_dir=${CVMFS_RESULT_LOCATION}/pkg_resources
pkg_build_dir=${CVMFS_RESULT_LOCATION}/pkg_result

# sanity checks
[ ! -d $pkg_install_dir ]           || die "build directory was used before ($pkg_install_dir exists)"
[ ! -d $pkg_build_dir ]             || die "build directory was used before ($pkg_build_dir exists)"
[ ! -d $pkg_resource_dir ]          || die "build directory was used before ($pkg_resource_dir exists)"
command -v pkgbuild     > /dev/null 2>&1 || die "didn't find 'pkgbuild' utility"
command -v productbuild > /dev/null 2>&1 || die "didn't find 'productbuild' utility"
command -v tiffutil     > /dev/null 2>&1 || die "didn't find 'tiffutil' utility"

# setup environment
mkdir -p $pkg_install_dir
mkdir -p $pkg_build_dir
mkdir -p $pkg_resource_dir

# Preserve the legacy nightly-number interface.
set_cvmfs_version_sequence_from_nightly "$CVMFS_NIGHTLY_BUILD_NUMBER"

cvmfs_version="$(get_cvmfs_version "$CVMFS_SOURCE_LOCATION")"
echo "detected upstream version: $cvmfs_version"

echo "building CernVM-FS $cvmfs_version in '$CVMFS_RESULT_LOCATION' from '$CVMFS_SOURCE_LOCATION'"
cd $CVMFS_RESULT_LOCATION

# Every external is either vendored or explicitly taken from the system.  The
# default mode tries find_package() first, so whatever the build host has in
# the SDK or in Homebrew would end up as a runtime dependency of the package
# (Homebrew nettle, c-ares, the select()-based system libcurl, the system
# libsqlite3 that cvmfs would reconfigure process-wide).  Only zlib comes from
# the system: libz ships with macOS.
CVMFS_EXTERNALS_VENDORED="libcrypto;c-ares;curl;nettle;sqlite3;leveldb;pacparser;sparsehash;json;protobuf;libarchive"
CVMFS_EXTERNALS_EXCLUDE="${CVMFS_EXTERNALS_EXCLUDE-zlib}"

cmake -DCMAKE_INSTALL_PREFIX:PATH=$CVMFS_INSTALL_PREFIX          \
      -DBUILTIN_EXTERNALS=ON                            \
      -DBUILTIN_EXTERNALS_LIST="$CVMFS_EXTERNALS_VENDORED" \
      -DBUILTIN_EXTERNALS_EXCLUDE="$CVMFS_EXTERNALS_EXCLUDE" \
      -DCMAKE_CXX_STANDARD=11                           \
      -DBUILD_SERVER=no                                 \
      -DBUILD_SERVER_DEBUG=no                           \
      -DBUILD_UNITTESTS=no                              \
      -DCVMFS_MACFUSE=${CVMFS_MACFUSE:-ON}              \
      $OPENSSL_INCLUDE                                  \
      $CVMFS_SOURCE_LOCATION
make -j $(get_number_of_cpu_cores)

# Allowed: macFUSE, which the user installs, and OpenSSL, which is still found
# on the build host (find_package(OpenSSL)) and bundled below
for f in cvmfs/cvmfs2 cvmfs/libcvmfs_*.dylib; do
  [ -L $f ] && continue
  deps=$(otool -L $f | awk 'NR > 1 {print $1}' \
         | grep -v -e '^/usr/lib/' -e '^/System/' -e '^@rpath/libcvmfs_' \
                   -e '^/usr/local/lib/libcvmfs_' -e '^/usr/local/lib/libfuse' \
                   -e '/openssl' || true)
  [ -z "$deps" ] || die "$f has unexpected runtime dependencies: $deps"
  ! otool -L $f | grep -q -e '/usr/lib/libcurl' -e '/usr/lib/libsqlite3' \
    || die "$f links the system libcurl or libsqlite3"
done

cvmfs_build_tag="cvmfs-${cvmfs_version}"
echo "creating package: $cvmfs_build_tag"

echo "Installing cvmfs to $pkg_install_dir ..."
make install DESTDIR=$pkg_install_dir || die "failed to install"

# Bundle OpenSSL into lib/cvmfs: the pkg must work without Homebrew, and a
# separate directory keeps it from clashing with an Intel Homebrew in /usr/local
echo "bundling OpenSSL ..."
pkg_root=${pkg_install_dir}/${CVMFS_INSTALL_PREFIX}
bundle_dir=lib/cvmfs
mkdir -p $pkg_root/$bundle_dir
macho_files() {
  find $pkg_root -type f | while read f; do
    file -b "$f" | grep -q '^Mach-O' && echo "$f"
  done
}
modified=
changed=1
while [ $changed -eq 1 ]; do
  changed=0
  for f in $(macho_files); do
    for dep in $(otool -L $f | awk 'NR > 1 {print $1}' | grep '/openssl' || true); do
      dst=$CVMFS_INSTALL_PREFIX/$bundle_dir/$(basename $dep)
      [ "$dep" = "$dst" ] && continue
      if [ ! -e $pkg_root/$bundle_dir/$(basename $dep) ]; then
        [ -e $dep ] || die "cannot find $dep (from $f)"
        cp -L $dep $pkg_root/$bundle_dir/
        chmod 0755 $pkg_root/$bundle_dir/$(basename $dep)
        install_name_tool -id $dst $pkg_root/$bundle_dir/$(basename $dep)
        modified="$modified $pkg_root/$bundle_dir/$(basename $dep)"
      fi
      install_name_tool -change $dep $dst $f
      modified="$modified $f"
      changed=1
    done
  done
done
# install_name_tool invalidates the signature, unsigned arm64 code is killed
for f in $(echo $modified | tr ' ' '\n' | sort -u); do
  codesign --force --sign - $f
done
for f in $(macho_files); do
  deps=$(otool -L $f | awk 'NR > 1 {print $1}' \
         | grep -v -e '^/usr/lib/' -e '^/System/' -e '^@rpath/libcvmfs_' \
                   -e "^$CVMFS_INSTALL_PREFIX/lib/libcvmfs_" \
                   -e "^$CVMFS_INSTALL_PREFIX/lib/libfuse" \
                   -e "^$CVMFS_INSTALL_PREFIX/$bundle_dir/" || true)
  [ -z "$deps" ] || die "${f#$pkg_root/} has unbundled runtime dependencies: $deps"
done
echo "bundled: $(ls $pkg_root/$bundle_dir | tr '\n' ' ')"

echo "packaging up CernVM-FS ${cvmfs_version}..."
cvmfs_package="${pkg_build_dir}/${cvmfs_build_tag}-core.pkg"
pkgbuild --root             ${pkg_install_dir}/${CVMFS_INSTALL_PREFIX} \
         --scripts          ${pkg_basedir}/scripts                     \
         --identifier       $CVMFS_CORE_PKG_IDENTIFIER                 \
         --version          $cvmfs_version                             \
         --install-location $CVMFS_INSTALL_PREFIX                      \
         $cvmfs_package

echo "generating product package build environment..."
cvmfs_dist_file="${pkg_build_dir}/cvmfs.dist"
expand_template ${pkg_basedir}/cvmfs.dist.template > $cvmfs_dist_file
cp ${pkg_basedir}/resources/* ${pkg_resource_dir}
tiffutil -cat ${pkg_resource_dir}/cvmfs.png    \
              ${pkg_resource_dir}/cvmfs@2x.png \
         -out ${pkg_resource_dir}/cvmfs_retina.tif

echo "packaging up the production CernVM-FS package..."
product_package="${pkg_build_dir}/${cvmfs_build_tag}.pkg"
productbuild --distribution $cvmfs_dist_file  \
             --resources    $pkg_resource_dir \
             --package-path $pkg_build_dir    \
             $product_package

echo "removing intermediate CernVM-FS package..."
rm -f $cvmfs_package

# generating package map section for specific platform
if [ ! -z $CVMFS_CI_PLATFORM_LABEL ]; then
  echo "generating package map section for ${CVMFS_CI_PLATFORM_LABEL}..."
  generate_package_map "$CVMFS_CI_PLATFORM_LABEL" \
                       "${cvmfs_build_tag}.pkg"   \
                       ""                         \
                       ""                         \
                       ""                         \
                       ""                         \
                       ""
fi
