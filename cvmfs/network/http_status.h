/**
 * This file is part of the CernVM File System.
 */

#ifndef CVMFS_NETWORK_HTTP_STATUS_H_
#define CVMFS_NETWORK_HTTP_STATUS_H_

#include <string>

/**
 * -1 if digits is not a valid HTTP return code
 */
inline int ParseHttpCode(const char digits[3]) {
  int result = 0;
  int factor = 100;
  for (int i = 0; i < 3; ++i) {
    if ((digits[i] < '0') || (digits[i] > '9'))
      return -1;
    result += (digits[i] - '0') * factor;
    factor /= 10;
  }
  return result;
}


/**
 * Gets the status code out of "HTTP/1.1 200 OK". As of HTTP/2, there is neither
 * a minor version nor a reason: "HTTP/2 200".
 * Returns -1 if there is no valid code.
 */
inline int ParseHttpStatusLine(const std::string &status_line) {
  const size_t pos_space = status_line.find(' ');
  if (pos_space == std::string::npos)
    return -1;
  const size_t pos_code = status_line.find_first_not_of(' ', pos_space);
  if ((pos_code == std::string::npos) || (pos_code + 3 > status_line.length()))
    return -1;
  return ParseHttpCode(&status_line[pos_code]);
}

#endif  // CVMFS_NETWORK_HTTP_STATUS_H_
