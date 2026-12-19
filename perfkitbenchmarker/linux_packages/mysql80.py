# Copyright 2020 PerfKitBenchmarker Authors. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


"""Module containing mysql installation and cleanup functions."""

import logging
import re

from absl import flags
from perfkitbenchmarker import data
from perfkitbenchmarker import linux_virtual_machine
from perfkitbenchmarker import os_types
from perfkitbenchmarker import virtual_machine
from perfkitbenchmarker import vm_util

FLAGS = flags.FLAGS

_DISABLE_LOG_BIN = flags.DEFINE_boolean(
    'mysql_disable_log_bin',
    False,
    'Whether to disable binary logging in MySQL.',
)
INNODB_BUFFER_POOL_INSTANCES = flags.DEFINE_integer(
    'mysql_innodb_buffer_pool_instances',
    16,
    'Number of InnoDB buffer pool instances (innodb_buffer_pool_instances).',
    lower_bound=1,
    upper_bound=64,
)
INNODB_REDO_LOG_CAPACITY = flags.DEFINE_string(
    'mysql_innodb_redo_log_capacity',
    '16G',
    'InnoDB redo log capacity with optional K, M, or G unit suffix '
    '(innodb_redo_log_capacity). Example: 32G, 64G.',
)
flags.register_validator(
    INNODB_REDO_LOG_CAPACITY,
    lambda value: bool(re.fullmatch(r'^\d+[KMG]?$', value)),
    'mysql_innodb_redo_log_capacity must match <size>[K|M|G], e.g. 32G.',
)
INNODB_NUMA_INTERLEAVE = flags.DEFINE_boolean(
    'mysql_innodb_numa_interleave',
    True,
    'Whether to enable innodb_numa_interleave (1 when true, 0 when false).',
)
MAX_CONNECTIONS = flags.DEFINE_integer(
    'mysql_max_connections',
    4100,
    'Maximum simultaneous client connections (max_connections).',
    lower_bound=1,
)


MYSQL_PSWD = 'perfkitbenchmarker'
PACKAGE_NAME = 'mysql'

# OS dependent service defaults.
MYSQL_SERVICE_NAME = 'MYSQL_SERVICE_NAME'
MYSQL_CONFIG_PATH = 'MYSQL_CONFIG_PATH'
MYSQL_LOG_PATH = 'MYSQL_LOG_PATH'
OS_DEPENDENT_DEFAULTS = {
    os_types.DEBIAN: {
        MYSQL_SERVICE_NAME: 'mysql',
        MYSQL_CONFIG_PATH: '/etc/mysql/mysql.conf.d/mysqld.cnf',
        MYSQL_LOG_PATH: '/var/log/mysql/error.log',
    },
    os_types.RED_HAT: {
        MYSQL_SERVICE_NAME: 'mysqld',
        MYSQL_CONFIG_PATH: '/etc/my.cnf',
        MYSQL_LOG_PATH: '/var/log/mysqld.log',
    },
}
MYSQL_DEFAULT_PATH = '/var/lib/mysql'


class MysqldFailedToStartError(Exception):
  """Raised when mysqld fails to start."""

  pass


class MysqldFailedToStopError(Exception):
  """Raised when mysqld fails to stop."""

  pass


def YumInstall(vm):
  """Installs the mysql package on the VM."""
  vm.RemoteCommand('sudo dnf config-manager --enable mysql80-community')
  vm.RemoteCommand('sudo dnf config-manager --enable mysql-tools-community')
  vm.InstallPackages(
      'mysql-community-server mysql-community-client luajit  libaio screen '
      'mysql-community-libs'
  )
  _StopServiceIfRunning(vm)


def AptInstall(vm):
  """Installs the mysql package on the VM."""
  vm.RemoteCommand(
      'wget -c https://repo.mysql.com//mysql-apt-config_0.8.17-1_all.deb'
  )
  vm.RemoteCommand(
      'echo mysql-apt-config mysql-apt-config/select-server'
      ' select mysql-8.0 | sudo debconf-set-selections'
  )
  vm.RemoteCommand(
      'echo mysql-apt-config mysql-apt-config/select-product'
      ' select Ok | sudo debconf-set-selections'
  )
  vm.RemoteCommand(
      'sudo -E DEBIAN_FRONTEND=noninteractive dpkg -i'
      ' mysql-apt-config_0.8.17-1_all.deb'
  )

  _, stderr, code = vm.RemoteCommandWithReturnCode(
      'sudo apt-get update', ignore_failure=True
  )

  # Sometimes apt prints a warning to stderr but still succeeds. If we try to
  # fix it, we can break future apt and dpkg commands.
  if code and stderr:
    if 'public key is not available:' in stderr:
      # This error is due to mysql updated the repository and the public
      # key is not updated.
      # Import the updated public key
      match = re.match('.*NO_PUBKEY ([A-Z0-9]*)', stderr)
      if match:
        key = match.group(1)
        if vm.HasPackage('dirmngr'):
          vm.InstallPackages('dirmngr')
        vm.RemoteCommand(
            'sudo mkdir -p /root/.gnupg && sudo chmod 700 /root/.gnupg'
        )
        # Use the "gnupg-ring:" prefix so that GnuPG 2.1+ writes a legacy
        # binary OpenPGP keyring. Without it, gpg creates a keybox (.kbx)
        # file, which apt ignores in /etc/apt/trusted.gpg.d/ ("unsupported
        # filetype").
        vm.RemoteCommand(
            'sudo gpg --no-default-keyring --keyring'
            ' gnupg-ring:/etc/apt/trusted.gpg.d/mysql.gpg --keyserver'
            f' keyserver.ubuntu.com --recv-keys {key}'
        )
        # apt reads keyrings as the unprivileged _apt user.
        vm.RemoteCommand('sudo chmod 644 /etc/apt/trusted.gpg.d/mysql.gpg')
      else:
        raise RuntimeError('No public key found by regex.')
    else:
      raise RuntimeError(stderr)

  vm.RemoteCommand(
      'echo "mysql-server-8.0 mysql-server/root_password password '
      f'{MYSQL_PSWD}" | sudo debconf-set-selections'
  )
  vm.RemoteCommand(
      'echo "mysql-server-8.0 mysql-server/root_password_again '
      f'password {MYSQL_PSWD}" | sudo debconf-set-selections'
  )
  vm.InstallPackages('mysql-server')
  _StopServiceIfRunning(vm)


def _StopServiceIfRunning(vm):
  """Stop the MySQL systemd service, if one is running."""

  service_name = GetOSDependentDefaults(vm.OS_TYPE)[MYSQL_SERVICE_NAME]

  # If mysql is already running as a systemd service then stop it. But it's okay
  # if this fails, because mysql might not be running.
  vm.RemoteCommand(f'sudo systemctl stop {service_name}', ignore_failure=True)
  vm.RemoteCommand(
      f'sudo systemctl disable {service_name}', ignore_failure=True
  )
  # Make sure mysql is stopped, which is what we really wanted.
  _, _, code = vm.RemoteCommandWithReturnCode(
      'pgrep mysqld', ignore_failure=True
  )
  if not code:
    raise MysqldFailedToStopError()


def YumGetPathToConfig(vm):
  """Returns the path to the mysql config file."""
  del vm
  raise NotImplementedError


def AptGetPathToConfig(vm):
  """Returns the path to the mysql config file."""
  del vm
  return '/etc/mysql/mysql.conf.d/mysqld.cnf'


def YumGetServiceName(vm):
  """Returns the name of the mysql service."""
  del vm
  raise NotImplementedError


def AptGetServiceName(vm):
  """Returns the name of the mysql service."""
  del vm
  return 'mysql'


def ConfigureSystemSettings(vm: virtual_machine.VirtualMachine):
  """Percona system settings.

  These system settings are what Percona (consulting firm) applies to
  the mysql instances that they build for their customers.
  Currently tested for centos_stream9 and Ubuntu only.

  Args:
    vm: The VM to configure.
  """
  if vm.OS_TYPE not in os_types.LINUX_OS_TYPES:  # pyrefly: ignore[missing-argument]
    assert isinstance(vm, linux_virtual_machine.BaseLinuxMixin)
    logging.error(
        'System settings not configured for unsupported OS: %s', vm.os_info
    )
    return
  sysctl_append = 'sudo tee -a /etc/sysctl.conf'
  vm.RemoteCommand(f'echo "vm.swappiness=1" | {sysctl_append}')
  vm.RemoteCommand(f'echo "vm.dirty_ratio=15" | {sysctl_append}')
  vm.RemoteCommand(f'echo "vm.dirty_background_ratio=5" | {sysctl_append}')
  vm.RemoteCommand(f'echo "net.core.somaxconn=65535" | {sysctl_append}')
  vm.RemoteCommand(
      f'echo "net.core.netdev_max_backlog=65535" | {sysctl_append}'
  )
  vm.RemoteCommand(
      f'echo "net.ipv4.tcp_max_syn_backlog=65535" | {sysctl_append}'
  )
  vm.RemoteCommand(
      f'echo "net.ipv4.ip_local_port_range=4000 65000" | {sysctl_append}'
  )
  vm.RemoteCommand(f'echo "net.ipv4.tcp_tw_reuse=1" | {sysctl_append}')
  vm.RemoteCommand(f'echo "net.ipv4.tcp_fin_timeout=5" | {sysctl_append}')
  vm.RemoteCommand('sudo sysctl -p')

  limits_append = 'sudo tee -a /etc/security/limits.conf'
  vm.RemoteCommand(f'echo "*     soft    nofile  64000" | {limits_append}')
  vm.RemoteCommand(f'echo "*     hard    nofile  64000" | {limits_append}')
  vm.RemoteCommand(f'echo "*     soft    memlock unlimited" | {limits_append}')
  vm.RemoteCommand(f'echo "*     hard    memlock unlimited" | {limits_append}')

  auth_append = 'sudo tee -a /etc/pam.d/login'
  vm.RemoteCommand(f'echo "session required pam_limits.so" | {auth_append}')

  vm.Reboot()


def GetOSDependentDefaults(os_type: str) -> dict[str, str]:
  """Returns the OS family."""
  if os_type in os_types.RED_HAT_OS_TYPES:
    return OS_DEPENDENT_DEFAULTS[os_types.RED_HAT]
  elif os_type in os_types.DEBIAN_OS_TYPES:
    return OS_DEPENDENT_DEFAULTS[os_types.DEBIAN]
  else:
    raise ValueError(f'Unsupported OS type: {os_type}')


def WriteMysqlConfiguration(
    vm: virtual_machine.VirtualMachine,
    buffer_pool_size: str,
    server_id: int,
    config_template: str,
):
  """Write mysql configuration files."""
  remote_temp_config = '/tmp/my.cnf'
  remote_final_config = GetOSDependentDefaults(vm.OS_TYPE)[MYSQL_CONFIG_PATH]  # pyrefly: ignore[missing-argument]
  logrotation = 'mysql/logrotation'
  remote_temp_logrotation = '/tmp/logrotation'
  remote_final_logrotation = '/etc/logrotate.d/mysqld'
  remote_final_log_dir = GetOSDependentDefaults(vm.OS_TYPE)[MYSQL_LOG_PATH]  # pyrefly: ignore[missing-argument]
  context = {
      'scratch_dir': vm.GetScratchDir(),
      'server_id': str(server_id),
      'buffer_pool_size': buffer_pool_size,
      'buffer_pool_instances': INNODB_BUFFER_POOL_INSTANCES.value,
      'redo_log_capacity': INNODB_REDO_LOG_CAPACITY.value,
      'innodb_numa_interleave': int(INNODB_NUMA_INTERLEAVE.value),
      'max_connections': MAX_CONNECTIONS.value,
      'log_dir': remote_final_log_dir,
      'disable_log_bin': FLAGS.mysql_disable_log_bin,
  }

  vm.RenderTemplate(
      data.ResourcePath(config_template), remote_temp_config, context
  )
  vm.RemoteCommand(f'sudo cp {remote_temp_config} {remote_final_config}')
  vm.PushDataFile(logrotation, remote_temp_logrotation)
  vm.RemoteCommand(
      f'sudo cp {remote_temp_logrotation} {remote_final_logrotation}'
  )
  vm.RemoteCommand(f'sudo chmod 0644 {remote_final_logrotation}')

  # mysqld silently exits if /var/run/mysqld doesn't exist.
  vm.RemoteCommand('sudo mkdir -p /var/run/mysqld')
  vm.RemoteCommand('sudo chown mysql:mysql /var/run/mysqld')


def ConfigureAndStartServer(
    vm: virtual_machine.VirtualMachine,
):
  """Configure and start mysql."""
  # The default MySQL systemd unit file sets the open file limit to 100000.
  # Do the same here.
  vm.RemoteCommand(
      'echo "mysql soft nofile 100000" | sudo tee -a /etc/security/limits.conf'
  )
  vm.RemoteCommand(
      'echo "mysql hard nofile 100000" | sudo tee -a /etc/security/limits.conf'
  )

  # MySQL uses the mysql/ha.cnf.j2 template to set up the MySQL server.
  # The template uses the scratch directory to store the MySQL data and binary
  # log files.
  scratch_dir = vm.GetScratchDir()

  # We do not need to initialize the database if the scratch directory is the
  # default MySQL installation directory.
  if scratch_dir != MYSQL_DEFAULT_PATH:
    vm.RemoteCommand(f'sudo chown mysql:mysql {scratch_dir}')
    vm.RemoteCommand(
        f'sudo -u mysql -g mysql mysqld --initialize --datadir={scratch_dir}'
    )

  # Start the server.
  vm.RemoteCommand('sudo -g mysql -u mysql nohup mysqld &> /dev/null &')

  log_file_path = GetOSDependentDefaults(vm.OS_TYPE)[MYSQL_LOG_PATH]  # pyrefly: ignore[missing-argument]

  socket_file = f'{scratch_dir}/mysql.sock'

  # mysqld isn't ready until it's written a socket file.
  @vm_util.Retry(retryable_exceptions=(MysqldFailedToStartError,))
  def EnsureMysqldStarted():
    stdout, _ = vm.RemoteCommand(f'sudo file {socket_file}')
    # Get the log file to see for last server messages.
    vm.RemoteCommand(f'tail -n 5 {log_file_path}')
    if 'cannot open' in stdout:
      raise MysqldFailedToStartError()

  EnsureMysqldStarted()


def UpdatePassword(vm: virtual_machine.VirtualMachine, new_password: str):
  """Update the password of the root user."""
  log_path = GetOSDependentDefaults(vm.OS_TYPE)[MYSQL_LOG_PATH]  # pyrefly: ignore[missing-argument]
  password = vm.RemoteCommand(
      f'sudo grep "A temporary password" {log_path} | '
      'sed "s/.*generated for root@localhost: //"'
  )[0].strip()
  if not password:
    password = MYSQL_PSWD
  vm.RemoteCommand(
      f"""sudo mysql --connect-timeout=10 -uroot --password='{password}' """
      """--connect-expired-password -e "alter user 'root'@'localhost' """
      f'''identified by '{new_password}';"'''
  )
  vm.RemoteCommand('sudo touch /root/.my.cnf')
  vm.RemoteCommand(
      f"""echo "[client]\nuser=root\npassword='{new_password}'" | """
      """sudo tee -a /root/.my.cnf"""
  )
  tmp_path = '/tmp/update_passwords.sql'
  vm.RenderTemplate(
      data.ResourcePath('mysql/update_passwords.sql.j2'),
      tmp_path,
      {'password': new_password},
  )
  vm.RemoteCommand(f'sudo mysql -uroot -p"{new_password}"< {tmp_path}')


def CreateDatabase(
    vm: virtual_machine.VirtualMachine, password: str, db_name: str
):
  """Create test db."""
  tmp_path = '/tmp/create_db.sql'
  vm.RenderTemplate(
      data.ResourcePath('mysql/create_db.sql.j2'),
      tmp_path,
      {'database_name': db_name, 'password': password},
  )
  vm.RemoteCommand(f'sudo mysql -uroot -p"{password}"< {tmp_path}')


def SetupReplica(
    vm: virtual_machine.VirtualMachine, password: str, master_ip: str
):
  """Setup replica mysql server."""
  tmp_path = '/tmp/setup_repl.sql'
  vm.RenderTemplate(
      data.ResourcePath('mysql/setup_repl.sql.j2'),
      tmp_path,
      {'password': password, 'private_ip': master_ip},
  )
  vm.RemoteCommand(f'sudo mysql -uroot -p"{password}"< {tmp_path}')
