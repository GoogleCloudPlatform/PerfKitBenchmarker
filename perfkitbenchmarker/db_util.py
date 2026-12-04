"""Module containing database utility functions."""

import random
import secrets
import string

_PASSWORD_ALPHABET = string.ascii_letters + string.digits
# 26 chars (>128-bit CSPRNG entropy; <=30 for RDS Oracle, <=32 Spanner Omni).
_RANDOM_PASSWORD_SUFFIX_LENGTH = 21


def GenerateRandomDbPassword() -> str:
  """Generate a strong random password.

   # pylint: disable=line-too-long
  Reference:
  https://docs.microsoft.com/en-us/sql/relational-databases/security/password-policy?view=sql-server-ver15
  # pylint: enable=line-too-long

  Returns:
    A 26-character database password containing only ASCII alphanumerics and
    '-', starting with a letter and including upper, lower, digit, and '-'.
  """
  first = secrets.choice(string.ascii_letters)
  required = [
      secrets.choice(string.ascii_lowercase),
      secrets.choice(string.ascii_uppercase),
      secrets.choice(string.digits),
      '-',
  ]
  fully_random = [
      secrets.choice(_PASSWORD_ALPHABET)
      for _ in range(_RANDOM_PASSWORD_SUFFIX_LENGTH)
  ]
  rest = required + fully_random
  secrets.SystemRandom().shuffle(rest)
  return first + ''.join(rest)
