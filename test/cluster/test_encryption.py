#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import asyncio
import base64
import contextlib
import tempfile
import time
import glob
import os
import itertools
import logging
import subprocess
import json
import uuid

from test import DEBUG_MODES
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.internal_types import ServerInfo
from test.pylib.util import wait_for_cql_and_get_hosts
from test.pylib.tablets import get_all_tablet_replicas
from test.pylib.skip_types import skip_env
from test.pylib.sstable_files import glob_live_sstable_files

from test.pylib import nodetool

from test.pylib.encryption_provider import KeyProviderFactory, KeyProvider, make_key_provider_factory, KMSKeyProviderFactory, LocalFileSystemKeyProviderFactory
from test.cluster.util import new_test_keyspace, new_test_table, FeatureConfig
from test.cluster.dtest.tools.assertions import assert_one
from test.cqlpy.test_tools import _generate_key_for_shard

from typing import Callable, Coroutine

from cassandra import ConsistencyLevel
from cassandra.cluster import Session as CassandraSession, NoHostAvailable
from cassandra.protocol import ConfigurationException
from cassandra.auth import PlainTextAuthProvider
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
import pyarrow.parquet as pq
import pyarrow.parquet.encryption as pe

import pytest

logger = logging.getLogger(__name__)

@pytest.fixture(scope="function")
def workdir():
    # pylint: disable=missing-function-docstring
    with tempfile.TemporaryDirectory() as tmp_dir:
        yield tmp_dir

async def test_file_streaming_respects_encryption(manager: ScyllaClusterManager,
                                                  storage_config: FeatureConfig, workdir):
    # pylint: disable=missing-function-docstring
    cfg = {
        'tablets_mode_for_new_keyspaces': 'enabled',
    }
    cfg = storage_config.get_cluster_cfg(cfg)

    cmdline = ['--smp=1']
    servers = []
    servers.append(await manager.server_add(config=cfg, cmdline=cmdline))
    await manager.disable_tablet_balancing()

    cql = manager.cql
    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    ks_cmd = storage_config.get_keyspace_opts(
        "CREATE KEYSPACE ks WITH REPLICATION = {'class' : 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}")
    cql.execute(ks_cmd)
    cql.execute(f"""CREATE TABLE ks.t(pk text primary key) WITH scylla_encryption_options = {{
        'cipher_algorithm' : 'AES/ECB/PKCS5Padding',
        'secret_key_strength' : 128,
        'key_provider': 'LocalFileSystemKeyProviderFactory',
        'secret_key_file': '{workdir}/data_encryption_key'
    }}""")
    cql.execute("INSERT INTO ks.t(pk) VALUES('alamakota')")

    servers.append(await manager.server_add(config=cfg, cmdline=cmdline))

    tablet_replicas = await get_all_tablet_replicas(manager, servers[0], 'ks', 't')
    host_ids = await asyncio.gather(*[manager.get_host_id(s.server_id) for s in servers])
    await manager.api.move_tablet(servers[0].ip_addr, "ks", "t", host_ids[0], 0, host_ids[1], 0, tablet_replicas[0][0])

    rows = cql.execute("SELECT * from ks.t WHERE pk = 'alamakota'")
    assert len(list(rows)) == 1


def filter_ciphers(kp: KeyProviderFactory, ciphers=dict[str, list[int]]) -> list[tuple[str, len]]:
    """filter out ciphers based on provider caps"""
    if not ciphers:
        return [(None, None)]
    return [(cipher, length) for cipher in ciphers for length in ciphers[cipher] 
            if kp.supported_cipher(cipher, length)]

async def create_ks(manager: ScyllaClusterManager, replication_factor: int=1):
    """create test keyspace"""
    return new_test_keyspace(manager,
                             opts="with replication = {'class': 'NetworkTopologyStrategy', "
                             f"'replication_factor': {replication_factor}}}"
                             )


async def create_encrypted_cf(manager: ScyllaClusterManager, ks: str,
    columns: str=None,
    cipher_algorithm=None,
    secret_key_strength=None,
    compression=None,
    additional_options=None,
):
    """create test cf"""
    if additional_options is None:
        additional_options = {}
    if columns is None:
        columns = "key text PRIMARY KEY, c1 text, c2 text"
    options = {}
    if additional_options:
        options.update(additional_options)
    if cipher_algorithm:
        options.update({"cipher_algorithm": cipher_algorithm})
    if secret_key_strength:
        options.update({"secret_key_strength": secret_key_strength})

    extra = f'WITH scylla_encryption_options={options}'

    if compression is not None:
        extra = f"{extra} AND compression = {{ 'sstable_compression': '{compression}Compressor' }}"

    return new_test_table(manager, ks, columns, extra)

async def do_prepare_write_workload(cql: CassandraSession, table_name, key_ids, flush=True) -> list[str]:
    """write some data, returns list of written partition keys"""
    c1_values = ['value1']
    c2_values = ['value2']

    statement = cql.prepare(f"INSERT INTO {table_name} (key, c1, c2) VALUES (?, ?, ?)")
    statement.consistency_level = ConsistencyLevel.ALL

    await asyncio.gather(*[cql.run_async(statement, params) for params in
                           list(map(lambda x, y, z: [x, y, z], key_ids,
                                    itertools.cycle(c1_values),
                                    itertools.cycle(c2_values)))]
                                    )

    if flush:
        await nodetool.flush(cql, table_name)

    return key_ids


async def prepare_write_workload(cql: CassandraSession, table_name, flush=True, n: int = None) -> list[str]:
    """write some data, returns list of written partition keys"""
    key_ids = [f"k{x}" for x in range(n if n else 100)]
    return await do_prepare_write_workload(cql, table_name, key_ids, flush=flush)

async def read_verify_workload(cql: CassandraSession, table_name: str, keys: list[str]):
    """check written data using single-partition queries"""
    statement = cql.prepare(f"SELECT c1, c2 FROM {table_name} WHERE key = ?")
    rows = await asyncio.gather(*[cql.run_async(statement, [key]) for key in keys])
    for key, result in zip(keys, rows):
        assert len(list(result)) == 1, f"Expected 1 row for key={key}, got {len(list(result))}"

async def _smoke_test(manager: ScyllaClusterManager, key_provider: KeyProviderFactory,
                      ciphers: dict[str, list[int]], compression: str = None,
                      exception_handler: Callable[[Exception,str,str], None] = None,
                      options: dict = {},
                      num_servers: int = 1,
                      restart: Callable[[ScyllaClusterManager, list[ServerInfo], list[str]], Coroutine[None, None, None]] = None):
    """helper to create cluster, cfs, data and verify it after restart"""
    cfg = options | key_provider.configuration_parameters()

    servers: list[ServerInfo] = await manager.servers_add(servers_num = num_servers, config=cfg, auto_rack_dc='dc1')
    cql = manager.cql
    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

    async with await create_ks(manager, replication_factor = num_servers) as ks:
        # to reduce test time, create one cf for every alg/len combo we test.
        # avoids rebooting cluster for every check.
        async with contextlib.AsyncExitStack() as stack:
            cfs = []
            for cipher_algorithm, secret_key_strength in filter_ciphers(key_provider, ciphers):
                try:
                    additional_options = key_provider.additional_cf_options()
                    table_name = await stack.enter_async_context(
                        await create_encrypted_cf(manager, ks, cipher_algorithm=cipher_algorithm,
                                                  secret_key_strength=secret_key_strength,
                                                  compression=compression,
                                                  additional_options=additional_options
                                                  ))
                    keys = await prepare_write_workload(cql, table_name=table_name)
                    cfs.append((table_name, keys))
                except Exception as e:
                    if exception_handler:
                        exception_handler(e, cipher_algorithm, secret_key_strength)
                        continue
                    raise e
            # restart the cluster
            if restart:
                await restart(manager, servers, [table_name for table_name, _ in cfs])
                cql, _ = await manager.get_ready_cql(servers)
            else:
                await manager.rolling_restart(servers)
            for table_name, keys in cfs:
                await read_verify_workload(cql, table_name=table_name, keys=keys)

# default: 'AES/CBC/PKCS5Padding', length 128
supported_cipher_algorithms = {
    "": [],
    "AES/CBC/PKCS5Padding": [128, 192, 256],  # 192 has problem
    "AES/CBC": [128, 192, 256],  # 192 has problem
    "AES": [128, 192, 256],  # 192 has problem
    "AES/ECB/PKCS5Padding": [128, 192, 256],
    "AES/ECB": [128, 192, 256],
    # legacy algorithms, not supported in openssl 3.x
    # "DES/CBC/PKCS5Padding": [56],
    # "DES/CBC": [56],
    # "DES": [56],
    # 'DESede/CBC/PKCS5Padding': [112, 168],    # not support by Scylla, supported by DSE
    # 'Blowfish/CBC/PKCS5Padding': [32, 448],   # not support by Scylla, supported by DSE
    # "RC2/CBC/PKCS5Padding": [80, 128],  # [40, 80, 128]  # 40 to 128
    # "RC2/CBC": [80, 128],  # [40, 80, 128]  # 40 to 128
    # "RC2": [80, 128],  # [40, 80, 128]  # 40 to 128
}

async def test_supported_cipher_algorithms(manager, key_provider):
    """Checks our providers can operate the algos we claim"""
    errors = []
    def handler(e, cipher, length):
        logger.debug(str(e))
        errors.append(f"Cipher '{cipher}', length {length}, "
                      f"key provider {key_provider}' failed. Error {e}")

    await _smoke_test(manager, key_provider=key_provider, 
                      ciphers=supported_cipher_algorithms, 
                      exception_handler=handler)
    assert not errors, errors

async def test_wrong_cipher_algorithm(manager, key_provider):
    """Checks we reject non-valid cipher parameters/algos"""
    errors = []
    expected_errors = []

    broken_ciphers = {c: l for oc in supported_cipher_algorithms if oc
                      for l in [supported_cipher_algorithms[oc][:1]]
                      for a in ["Abc/", "/Abc", "Abc"] for c in [oc + a, a + oc]}

    def handler(e, cipher, length):
        try:
            raise e
        except (NoHostAvailable, ConfigurationException) as exc_details:
            error_str = str(exc_details)
            logger.debug(error_str)
            assert (
                f"Invalid algorithm string: {cipher}" in error_str
                or ("Invalid algorithm" in error_str and cipher in error_str)
                or "Could not write key file" in error_str
                or ("[Server error] message=" in error_str and "abc" in error_str)
                or "non-supported padding option" in error_str
                or "routines::unsupported" in error_str
            ), error_str
            expected_errors.append(e)
        except Exception as exc:
            errors.append(f"Unexpected exception: {exc}. Encryption options: "
                          f"'key_provider': '{key_provider}', 'cipher_algorithm': "
                          f"'{cipher}', 'secret_key_strength': {length}")
            logger.debug(errors[-1])

    await _smoke_test(manager, key_provider=key_provider, 
                      ciphers=broken_ciphers, 
                      exception_handler=handler)

    # TODO: Uncomment next line when issue https://github.com/scylladb/scylla-enterprise/issues/1973 will be resolve
    # assert not unexpected_success, "Negative tests succeeded unexpectedly: %s" % '\n'.join(unexpected_success)

    assert not errors, errors
    assert len(expected_errors) == len(broken_ciphers), expected_errors

@pytest.mark.parametrize(argnames="compression", argvalues=("LZ4", "Snappy", "Deflate"))
async def test_encryption_table_compression(manager, tmpdir, suite_log_dir, compression, scylla_binary):
    """Test compression + ear"""
    logger.debug("---- Test with compression: %s -----", compression)
    async with make_key_provider_factory(KeyProvider.local, tmpdir, suite_log_dir, scylla_binary) as key_provider:
        await _smoke_test(manager, key_provider,
                          ciphers={"AES/CBC/PKCS5Padding": [128]},
                          compression=compression)


async def test_reboot(manager, key_provider):
    """Tests SIGKILL restart of 3-node cluster"""
    async def restart(manager: ScyllaClusterManager, servers: list[ServerInfo], table_names: list[str]):
        # pylint: disable=unused-argument
        for s in servers:
            await manager.server_stop(s.server_id, convict=False)
            await manager.server_start(s.server_id)

    num_servers = 3
    # Replicated provider cannot handle hard reboot of cluster safely.
    # We can't be sure keys are propagated such that they are reachable
    # for restarted nodes. However, using single node the test can run,
    # though obviously somewhat lamely.
    if key_provider.key_provider == KeyProvider.replicated:
        num_servers = 1

    options = {"commitlog_sync": "batch"}
    await _smoke_test(manager, key_provider=key_provider, 
                      ciphers={"AES/CBC/PKCS5Padding": [128]},
                      options=options,
                      num_servers=num_servers,
                      restart=restart)

def get_sstables(node_workdir, ks:str, table:str, sst_type = None):
    """Glob sstable files (of type) of live sstables at node_workdir"""
    base_pattern = os.path.join(node_workdir, "data", f"{ks}*", f"{table}-*", f"*{'-' + sst_type if sst_type else ''}.db")
    # The files of the sstables deleted by e.g. upgrade_sstables can still be there.
    return glob_live_sstable_files(base_pattern)

async def get_sstable_metadata(manager: ScyllaClusterManager, server: ServerInfo, keyspace: str, column_family: str):
    """Load scylla metadata component sstables for server and cf"""
    scylla_path = await manager.server_get_exe(server.server_id)
    node_workdir = await manager.server_get_workdir(server.server_id)
    scylla_sstables = get_sstables(node_workdir, keyspace, column_family, 'Scylla')
    res = subprocess.check_output([scylla_path, "sstable", "dump-scylla-metadata",
                                   "--scylla-yaml-file",
                                   os.path.join(node_workdir, "conf", "scylla.yaml"),
                                   "--sstables"] + scylla_sstables,
                                  stderr=subprocess.PIPE)
    # The output is valid UTF-8, also with binary extension attributes, such
    # as the bit mask of encrypted_components.
    scylla_metadata = json.loads(res.decode('utf-8'))
    return scylla_metadata

async def validate_sstables_encryption(manager: ScyllaClusterManager, server: ServerInfo, table_name: str, encrypted:bool, expected_data=None):
    """Verify sstables for table encrypted or not"""
    keyspace, column_family  = table_name.split(".")
    scylla_path = await manager.server_get_exe(server.server_id)
    async with nodetool.no_autocompaction_context(manager.cql, table_name):
        scylla_metadata = await get_sstable_metadata(manager, server, keyspace, column_family)
        logger.debug("validate_sstables_encrypted(): scylla_metadata=%s", scylla_metadata)

        encrypt_opts = ["scylla_encryption_options" in metadata.get("extension_attributes", {}) 
                        for _, metadata in scylla_metadata['sstables'].items()]

        assert encrypt_opts, encrypt_opts # should not be empty

        if encrypted:
            assert all(encrypt_opts), encrypt_opts
        else:
            assert not any(encrypt_opts), encrypt_opts

        if expected_data is not None:
            node_workdir = await manager.server_get_workdir(server.server_id)
            sstables = get_sstables(node_workdir, keyspace, column_family)
            res = subprocess.check_output([scylla_path, "sstable", "query",
                                           "--scylla-yaml-file", 
                                           os.path.join(node_workdir, "conf", "scylla.yaml"),
                                           "--output-format", "json", "--sstables"] + sstables,
                                          stderr=subprocess.PIPE)
            scylla_data = json.loads(res.decode('utf-8', 'ignore'))
            actual_data = [list(r.values()) for r in scylla_data]
            assert actual_data == expected_data


async def test_alter(manager, key_provider):
    """Tests altering encrypted CF:s and verify sstable data"""
    async def restart(manager: ScyllaClusterManager, servers: list[ServerInfo], table_names: list[str]):
        cql = manager.cql
        expected_data = [list(row._asdict().values()) 
                         for row in cql.execute(f"SELECT * FROM {table_names[0]}")]
        logger.info("expected_data=%s", expected_data)
        # we cannot use tools like scylla sstable with replicated provider
        # and read encrypted tables.
        if key_provider.key_provider != KeyProvider.replicated:
            await validate_sstables_encryption(manager, servers[0],
                                               table_names[0], True,
                                               expected_data=expected_data)
        # disable encryption
        cql = manager.cql
        cql.execute(f"ALTER TABLE {table_names[0]} with "
                    "scylla_encryption_options={'key_provider':'none'}")
        table_desc = cql.execute(f"DESC {table_names[0]}").one().create_statement
        assert "key_provider" not in table_desc, f"key_provider isn't disabled, schema:\n {table_desc}"
        await manager.api.keyspace_upgrade_sstables(servers[0].ip_addr, table_names[0].split(".")[0])

        await validate_sstables_encryption(manager, servers[0],
                                           table_names[0], False,
                                           expected_data=expected_data)

        await read_verify_workload(cql, table_name=table_names[0], keys=[row[0] for row in expected_data])
        # enable encryption again
        options = key_provider.additional_cf_options()
        cql.execute(f"ALTER TABLE {table_names[0]} with scylla_encryption_options={options}")
        await manager.api.keyspace_upgrade_sstables(servers[0].ip_addr, table_names[0].split(".")[0])
        table_desc = cql.execute(f"DESC {table_names[0]}").one().create_statement
        assert options["key_provider"] in table_desc, f"key_provider set, schema:\n {table_desc}"
        await manager.rolling_restart(servers)

    await _smoke_test(manager, key_provider=key_provider, 
                      ciphers={"AES/CBC/PKCS5Padding": [128]},
                      restart=restart)

async def test_per_table_master_key(manager: ScyllaClusterManager, tmpdir, suite_log_dir):
    """Test per table KMS master key"""
    class MultiAliasKMSProvider (KMSKeyProviderFactory):
        """Special KMS using different master keys for each table"""
        def __init__(self, tmpdir, log_dir):
            super(MultiAliasKMSProvider, self).__init__(tmpdir, log_dir)
            self.key_count: int = 0
            self.key_ids: list = []
            self.aliases: list = []

        def additional_cf_options(self):
            alias_name = f"alias/Scylla-test-{self.key_count}"
            key_id = self.create_master_key(alias_name=alias_name)
            self.key_ids.append(key_id)
            self.aliases.append(alias_name)
            self.key_count += 1
            return super().additional_cf_options() | {"master_key": alias_name}

    async with MultiAliasKMSProvider(tmpdir, suite_log_dir) as kp:
        async def restart(manager: ScyllaClusterManager, servers: list[ServerInfo],
                          table_names: list[str]):
            await manager.rolling_restart(servers)
            i = 0
            for table_name in table_names:
                keyspace, column_family  = table_name.split(".")
                await validate_sstables_encryption(manager, servers[0],
                                                   table_name, True)
                async with nodetool.no_autocompaction_context(manager.cql, table_name):
                    scylla_metadata = await get_sstable_metadata(manager, servers[0], 
                                                                 keyspace, column_family)
                    table_key_ids = [metadata.get("extension_attributes", {})["scylla_key_id"]
                                          for _, metadata in scylla_metadata['sstables'].items()]
                    key_id = kp.key_ids[i]
                    i = i + 1
                    # AWS KMS key ids are encoded as encrypting key + encrypted data, thus
                    # the ID we got when creating the key earlier should be visible in 
                    # the metadata identifier
                    assert all([key_id in table_key_id for table_key_id in table_key_ids])

        await _smoke_test(manager, kp,
                          ciphers={"AES/CBC/PKCS5Padding": [128, 256]},
                          restart=restart)


async def test_non_existant_table_master_key(manager: ScyllaClusterManager, tmpdir, suite_log_dir):
    """Test we fail properly if using a non-existant master key"""
    class NoSuchKeyKMSProvider (KMSKeyProviderFactory):
        """Special KMS using nonexisting master key"""
        def additional_cf_options(self):
            return super().additional_cf_options() | {"master_key": "alias/NoSuchKey"}

    async with NoSuchKeyKMSProvider(tmpdir, suite_log_dir) as kp:
        with pytest.raises(Exception):
            await _smoke_test(manager, kp, ciphers={"AES/CBC/PKCS5Padding": [128]})

async def test_system_auth_encryption(manager: ScyllaClusterManager, tmpdir):
    cfg = {"authenticator": "org.apache.cassandra.auth.PasswordAuthenticator", 
               "authorizer": "org.apache.cassandra.auth.CassandraAuthorizer",
                "commitlog_sync": "batch" }

    servers: list[ServerInfo] = await manager.servers_add(servers_num = 1, config=cfg, 
                                                          driver_connect_opts={'auth_provider': PlainTextAuthProvider(username='cassandra', password='cassandra')})
    cql = manager.cql
    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

    async def grep_database_files(pattern: str, path: str, files: str, expect:bool):
        pattern_found_counter = 0
        pbytes = pattern.encode("utf-8")
        for server in servers:
            node_workdir = await manager.server_get_workdir(server.server_id)
            dirname = os.path.join(node_workdir, path)
            file_paths = glob.glob(os.path.join(dirname, files), recursive=True)
            file_paths = [f for f in file_paths if os.path.isfile(f) and not os.path.islink(f)]

            for file_path in file_paths:
                try:
                    with open(file_path, 'rb') as f:
                        data = f.read()
                        if pbytes in data:
                            pattern_found_counter += 1
                            logger.debug("Pattern '%s' found in %s", pattern, file_path)
                except FileNotFoundError:
                    pass # assume just compacted away

        if expect:
            assert pattern_found_counter > 0
        else:
            assert pattern_found_counter == 0

    async def verify_system_info(expect: bool):
        user = f"user_{str(uuid.uuid4())}".replace('-','_')
        pwd = f"pwd_{str(uuid.uuid4())}"
        cql.execute(f"CREATE USER {user} WITH PASSWORD '{pwd}' NOSUPERUSER")
        assert_one(cql, f"LIST ROLES of {user}", [user, False, True, {}])

        logger.debug("Verify PART 1: check commitlogs -------------")

        await grep_database_files(pwd, "commitlog", "**/*.log", False)
        await grep_database_files(user, "commitlog", "**/*.log", expect)

        salted_hash = None
        system_auth = None
        for ks in ['system', 'system_auth_v2', 'system_auth']:
            try:
                # We could have looked for any role/salted_hash pair, but we
                # already know a role "cassandra" exists (we just used it to
                # connect to CQL!), so let's just use that role.
                salted_hash = cql.execute(f"SELECT salted_hash FROM {ks}.roles WHERE role = '{user}'").one().salted_hash
                system_auth = ks
                break
            except:
                pass

        assert salted_hash is not None
        assert system_auth is not None
        await grep_database_files(salted_hash, "commitlog", "**/*.log", expect)

        rand_comment = f"comment_{str(uuid.uuid4())}"

        async with await create_ks(manager) as ks:
            async with new_test_table(manager, ks, "key text PRIMARY KEY, c1 text, c2 text") as table:
                cql.execute(f"ALTER TABLE {table} WITH comment = '{rand_comment}'")
                await grep_database_files(rand_comment, "commitlog/schema", "**/*.log", expect)
                # Note: original test did greping in sstables. This does no longer work
                # since all system tables are compressed, and thus binary greping will 
                # not work. We could do scylla sstable dump-data and grep in the json,
                # but this is somewhat pointless as this would, if it handles it, just
                # decrypt the info from the sstable, thus we can't really verify anything.
                # We could maybe check that the expected system tables are in fact encrypted,
                # though this is more a promise than guarantee... Also, the only tables
                # encrypted are paxos and batchlog -> pointless

    await verify_system_info(True) # not encrypted

    cfg = {"system_info_encryption": {
        "enabled": True, 
        "key_provider": "LocalFileSystemKeyProviderFactory"},
        "system_key_directory": os.path.join(tmpdir, "resources/system_keys")
        }

    for server in servers:
        await manager.server_update_config(server.server_id, config_options=cfg)
        await manager.server_restart(server.server_id)

    await manager.rolling_restart(servers)

    await verify_system_info(False) # should not see stuff now


async def test_system_encryption_reboot(manager: ScyllaClusterManager, tmpdir):
    """Tests SIGKILL restart of encrypted node"""
    async def restart(manager: ScyllaClusterManager, servers: list[ServerInfo], table_names: list[str]):
        # pylint: disable=unused-argument
        for s in servers:
            await manager.server_stop(s.server_id, convict=False)
            await manager.server_start(s.server_id)

    options = {"commitlog_sync": "batch",
               "system_info_encryption": {
                   "enabled": True,
                   "key_provider": "LocalFileSystemKeyProviderFactory"
                   }
                   }

    async with LocalFileSystemKeyProviderFactory(tmpdir) as kp:
        await _smoke_test(manager, key_provider=kp, 
                          ciphers={"AES/CBC/PKCS5Padding": [128]},
                          options=options,
                          restart=restart)

def millis_now():
    return time.perf_counter_ns() / 1_000_000

@pytest.mark.parametrize(
        "provider", [ KeyProvider.kms, KeyProvider.gcp, KeyProvider.azure ]
)
@pytest.mark.skip_mode(mode=DEBUG_MODES, reason='slow test with timing dependencies')
async def test_keycache_does_not_expire_when_active(manager, tmpdir, suite_log_dir, scylla_binary, provider):
    """
    Reproduces (and tests) two nightmare conditions for remote key providers:
    1.) Keys only being used on shards != 0. This can, if cache values are
        bad, lead to values expiring on shard 0 while they are still actually
        being used on other shards.
    2.) Even if we also refresh shard 0 (at least via other shard refresh calls),
        if a remote is inaccessible long enough, we will fail all reload attempts
        and eventually reach expiration anyway. Calls from other shards will not
        help this, as reload counts into expiry
        Now, a key actually being in use will become expired even though we
        have not verified it should be discarded.

    This is a rather slow test, and has some timing dependency, i.e. if we stall
    such that the assumed cache reloads do not happen, it can fail "spuriously",
    however, upping the timeouts makes the test slower overall.
    """

    # Doing this only with fake GCP/AWS/AZURE kms. Because we control this mock, and can make
    # it do server errors on demand.
    async with make_key_provider_factory(provider, tmpdir, suite_log_dir, scylla_binary) as key_provider:
        # if we happen to run "real" anything...
        if not key_provider.can_create_error_state_object():
            skip_env("Key provider cannot create an error-state object")
        async with key_provider.create_error_state_object() as error_state:
            options = error_state.configuration_parameters()
            additional_options = error_state.additional_cf_options()
            expiry_ms = 2000
            refresh_ms = 200 # set real low to reduce risk of flakiness.
            epconf = error_state.get_endpoint_config(options)
            epconf['key_cache_expiry'] = f'{expiry_ms}ms'
            epconf['key_cache_refresh'] = f'{refresh_ms}ms'

            cmd = ['--smp', '2']
            await manager.servers_add(servers_num = 1, config=options, cmdline=cmd)
            cql = manager.get_cql()

            logger.info("Creating shard 1 keys")
            all_keys_for_shard = _generate_key_for_shard(scylla_binary, 2, 1)
            keys = list(itertools.islice(all_keys_for_shard, 20))

            logger.info("Creating shard 0 keys")
            all_keys_for_shard0 = _generate_key_for_shard(scylla_binary, 2, 0)
            keys0 = list(itertools.islice(all_keys_for_shard0, 10))

            async with new_test_keyspace(manager,opts="with replication = {'class': 'SimpleStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}") as ks:
                columns = "key int PRIMARY KEY, c1 text, c2 text"
                async with await create_encrypted_cf(manager, ks, additional_options=additional_options, columns=columns) as table_name:
                    logger.info("Doing shard 0 workload")
                    await do_prepare_write_workload(cql, table_name, keys)
                    cql.execute(f"SELECT * from {table_name}") # make sure reading keys are made available

                    logger.info("Putting key server into error mode")
                    error_state.enter_error_state(True)

                    start = millis_now()
                    last = start
                    now = last

                    try:
                        # Do inserts on shard 1 until we've exceeded the expiry enough.
                        # Depending on cache values, this could have let the keys on
                        # shard 0 expire since remote is not reachable
                        while (now - start) < (expiry_ms*8):
                            await asyncio.sleep(expiry_ms / float(2000))
                            now = millis_now()
                            try:
                                logger.info("Doing shard 1 workload")
                                await do_prepare_write_workload(cql, table_name, keys)
                            except Exception as e:
                                if (now - last) > expiry_ms:
                                    skip_env(f"Sleep took too long. Expiry might have happened: {e}")
                                raise e
                            last = millis_now()

                        # If we kept alive cached keys even though we get server
                        # errors, this should be fine to do. If not, this will fail
                        # with a somewhat lengthy timeout for the flush call
                        logger.info("Doing shard 0 workload")
                        await do_prepare_write_workload(cql, table_name, keys0)
                    finally:
                        error_state.enter_error_state(False)


def _local_scylla_key(key_file: str, cipher: str, strength: int) -> bytes:
    """The key of the local-file key provider for `cipher` and `strength`.
    Each line of the key file is `<cipher>:<strength>:<base64 key>`."""
    with open(key_file) as f:
        for line in f:
            c, s, key = line.strip().rsplit(":", 2)
            if c == cipher and int(s) == strength:
                return base64.b64decode(key)
    raise KeyError(f"no {cipher}:{strength} key in {key_file}")


def _scylla_kek(scylla_key: bytes, info: bytes, length: int) -> bytes:
    """HKDF-SHA256 of a Scylla key with no salt, as Scylla derives the
    key-encryption key and its ID for Parquet modular encryption."""
    return HKDF(algorithm=hashes.SHA256(), length=length, salt=None, info=info).derive(scylla_key)


def _key_material(data: bytes) -> dict:
    """The PKMT1 key material in the unencrypted FileCryptoMetaData of a
    Parquet file with modular encryption. The JSON object is flat."""
    start = data.index(b'{"keyMaterialType"')
    return json.loads(data[start:data.index(b"}", start) + 1])


async def test_parquet_data_file_outside_reader(manager: ScyllaClusterManager, workdir):
    """A Parquet tool with access to the keys reads the Data file of an
    encrypted table with Parquet modular encryption in place.

    The node writes Parquet sstables of a table that uses the local-file key
    provider. Arrow reads Data.parquet with a KmsClient that does what the
    user documentation describes: it reads the Scylla key from the key file
    that `masterKeyID` names and derives the key-encryption key from it with
    HKDF. `scylla sstable` dumps and validates the same sstable."""
    cipher, strength = "AES/CBC/PKCS5Padding", 128
    key_file = os.path.join(workdir, "data_encryption_key")
    # Every new user table gets Parquet sstables.
    server = await manager.server_add(cmdline=["--smp=1"], append_env={"SCYLLA_TEST_SSTABLE_DATA_FORMAT_DEFAULT": "parquet"})
    cql = manager.get_cql()
    rows = {pk: f"value {pk}" for pk in range(100)}
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks:
        await cql.run_async(f"""CREATE TABLE {ks}.t (pk int PRIMARY KEY, v text)
            WITH scylla_encryption_options = {{'key_provider': 'LocalFileSystemKeyProviderFactory', 'secret_key_file': '{key_file}',
            'cipher_algorithm': '{cipher}', 'secret_key_strength': {strength}}}""")
        stmt = cql.prepare(f"INSERT INTO {ks}.t (pk, v) VALUES (?, ?)")
        await asyncio.gather(*[cql.run_async(stmt, [pk, v]) for pk, v in rows.items()])
        await manager.api.keyspace_flush(server.ip_addr, ks, "t")

        node_workdir = await manager.server_get_workdir(server.server_id)
        # One sstable for each tablet.
        data_files = glob_live_sstable_files(os.path.join(node_workdir, "data", ks, "t-*", "*-Data.parquet"))
        assert data_files
        host_id = await manager.get_host_id(server.server_id)
        scylla_key = _local_scylla_key(key_file, cipher, strength)

        class ScyllaLocalFileKmsClient(pe.KmsClient):
            """The KmsClient of the user documentation, for the local-file provider."""
            def __init__(self, config):
                super().__init__()
                assert config.kms_instance_id == "scylla:local"
                self.cipher = config.custom_kms_conf["cipher_algorithm"]
                self.strength = int(config.custom_kms_conf["secret_key_strength"])

            def wrap_key(self, key_bytes, master_key_identifier):
                raise NotImplementedError("read only")

            def unwrap_key(self, wrapped_key, master_key_identifier):
                key = _local_scylla_key(master_key_identifier, self.cipher, self.strength)
                return _scylla_kek(key, b"scylla parquet kek v1", 32)

        decryption = pe.CryptoFactory(ScyllaLocalFileKmsClient).file_decryption_properties(
            pe.KmsConnectionConfig(custom_kms_conf={"cipher_algorithm": cipher, "secret_key_strength": str(strength)}))
        scylla_path = await manager.server_get_exe(server.server_id)
        tool_args = ["--scylla-yaml-file", os.path.join(node_workdir, "conf", "scylla.yaml")]
        read_by_arrow = {}
        read_by_tool = {}
        for data_file in data_files:
            with open(data_file, "rb") as f:
                data = f.read()
            assert data[:4] == b"PARE" and data[-4:] == b"PARE"

            # The key material names the key, and its KEK ID is derived from the key.
            material = _key_material(data)
            assert material["kmsInstanceID"] == "scylla:local"
            assert material["masterKeyID"] == key_file
            assert material["wrappedKEK"] == ""
            assert material["scyllaCipherAlgorithm"] == cipher and material["scyllaSecretKeyStrength"] == strength
            assert material["scyllaWriterHostID"] == host_id
            assert base64.b64decode(material["keyEncryptionKeyID"]) == _scylla_kek(scylla_key, b"scylla parquet kek id v1", 16)

            table = pq.read_table(data_file, decryption_properties=decryption)
            read_by_arrow.update(zip(table.column("pk").to_pylist(), table.column("v").to_pylist()))
            # Without the keys, Arrow cannot read the file.
            with pytest.raises(Exception):
                pq.read_table(data_file)

            # scylla sstable takes the key of the Data file from Scylla.db.
            out = json.loads(subprocess.check_output([scylla_path, "sstable", "validate-checksums", *tool_args, data_file]))
            assert out["sstables"][data_file] == {"has_checksums": True, "has_digest": True, "valid": True}
            out = json.loads(subprocess.check_output([scylla_path, "sstable", "dump-scylla-metadata", *tool_args, data_file]))
            assert out["sstables"][data_file]["extension_attributes"]["scylla_parquet_dek"].startswith("0x01")
            out = json.loads(subprocess.check_output([scylla_path, "sstable", "query", *tool_args, "--output-format", "json", data_file]))
            read_by_tool.update({r["pk"]: r["v"] for r in out})
        assert read_by_arrow == rows
        assert read_by_tool == rows


def _parquet_dek_attribute(scylla_path: str, tool_args: list[str], data_file: str) -> bytes:
    """The `scylla_parquet_dek` attribute of Scylla.db of the sstable of
    `data_file`: version | flags | KEK ID (16 bytes) | key."""
    out = json.loads(subprocess.check_output([scylla_path, "sstable", "dump-scylla-metadata", *tool_args, data_file]))
    value = out["sstables"][data_file]["extension_attributes"]["scylla_parquet_dek"]
    assert value.startswith("0x")
    return bytes.fromhex(value[2:])


async def _move_all_tablets(manager: ScyllaClusterManager, ks: str, table: str, src: ServerInfo, dst: ServerInfo):
    """Moves every tablet of `ks.table` from `src` to `dst`."""
    src_host = await manager.get_host_id(src.server_id)
    dst_host = await manager.get_host_id(dst.server_id)
    for tablet in await get_all_tablet_replicas(manager, src, ks, table):
        assert tablet.replicas == [(src_host, 0)]
        await manager.api.move_tablet(src.ip_addr, ks, table, src_host, 0, dst_host, 0, tablet.last_token)


@pytest.mark.parametrize("receiver", ["encrypted", "unencrypted", "file"])
async def test_parquet_file_streaming(manager: ScyllaClusterManager, workdir, receiver):
    """Tablet migration moves the Parquet Data file of an encrypted table as
    it is, and the node that receives it protects its key (section 7 of the
    design of Parquet modular encryption).

    Each node encrypts user tables with its own key (user_info_encryption).
    - `encrypted`: the receiver wraps the data key of the file under its own
      key in Scylla.db. The key material in the file stays the sender's.
    - `unencrypted`: the receiver has no encryption configured, so it stores
      the data key unwrapped, warns, and counts it in a metric. Moving the
      tablet back wraps the key again under the sender's key.
    - `file`: the table uses file-level encryption for the Data file, which
      the receiver applies with its own key.
    In every case the receiver reads the rows, and `scylla sstable` validates
    the checksums of the received sstables."""
    cipher, strength = "AES/CBC/PKCS5Padding", 128

    def node_config(name: str, encrypted: bool) -> dict:
        cfg = {"tablets_mode_for_new_keyspaces": "enabled"}
        if encrypted:
            cfg["user_info_encryption"] = {"enabled": True, "key_provider": "LocalFileSystemKeyProviderFactory",
                                           "secret_key_file": os.path.join(workdir, f"{name}_key"),
                                           "cipher_algorithm": cipher, "secret_key_strength": strength}
        return cfg

    # Every new user table gets Parquet sstables.
    parquet_env = {"SCYLLA_TEST_SSTABLE_DATA_FORMAT_DEFAULT": "parquet"}

    def kek_id(name: str) -> bytes:
        return _scylla_kek(_local_scylla_key(os.path.join(workdir, f"{name}_key"), cipher, strength), b"scylla parquet kek id v1", 16)

    async def received_data_files(server: ServerInfo) -> list[str]:
        node_workdir = await manager.server_get_workdir(server.server_id)
        return glob_live_sstable_files(os.path.join(node_workdir, "data", ks, "t-*", "*-Data.parquet"))

    async def tool(server: ServerInfo) -> tuple[str, list[str]]:
        node_workdir = await manager.server_get_workdir(server.server_id)
        return await manager.server_get_exe(server.server_id), ["--scylla-yaml-file", os.path.join(node_workdir, "conf", "scylla.yaml")]

    async def check_received(server: ServerInfo, wrapped_by: str | None) -> list[str]:
        """Checks the received sstables of `server`. Their data key is
        wrapped with the key of node `wrapped_by`, or unwrapped if None.
        Returns their Data files."""
        data_files = await received_data_files(server)
        assert data_files
        scylla_path, tool_args = await tool(server)
        for data_file in data_files:
            with open(data_file, "rb") as f:
                data = f.read()
            if receiver == "file":
                assert data[-4:] not in (b"PARE", b"PAR1")
            else:
                assert data[-4:] == b"PARE"
                assert data in sent
                assert base64.b64decode(_key_material(data)["keyEncryptionKeyID"]) == kek_id("sender")
                attr = _parquet_dek_attribute(scylla_path, tool_args, data_file)
                assert attr[0] == 1
                if wrapped_by:
                    assert attr[1] == 0 and attr[2:18] == kek_id(wrapped_by)
                else:
                    assert attr[1] == 1 and attr[2:18] == bytes(16)
            out = json.loads(subprocess.check_output([scylla_path, "sstable", "validate-checksums", *tool_args, data_file]))
            assert out["sstables"][data_file] == {"has_checksums": True, "has_digest": True, "valid": True}
        assert {r.pk: r.v for r in await cql.run_async(f"SELECT pk, v FROM {ks}.t")} == rows
        return data_files

    def unwrapped_keys(metrics) -> float:
        return metrics.get("scylla_encryption_parquet_unwrapped_data_keys") or 0

    sender = await manager.server_add(config=node_config("sender", True), cmdline=["--smp=1"], append_env=parquet_env)
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    rows = {pk: f"value {pk}" for pk in range(100)}
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks:
        scheme = "file" if receiver == "file" else "modular"
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v text) WITH parquet_encryption = '{scheme}'")
        stmt = cql.prepare(f"INSERT INTO {ks}.t (pk, v) VALUES (?, ?)")
        await asyncio.gather(*[cql.run_async(stmt, [pk, v]) for pk, v in rows.items()])
        await manager.api.keyspace_flush(sender.ip_addr, ks, "t")
        sent = set()
        for data_file in await received_data_files(sender):
            with open(data_file, "rb") as f:
                sent.add(f.read())

        node = await manager.server_add(config=node_config("receiver", receiver != "unencrypted"), cmdline=["--smp=1"],
                                        append_env=parquet_env)
        log = await manager.server_open_log(node.server_id)
        await _move_all_tablets(manager, ks, "t", sender, node)
        data_files = await check_received(node, None if receiver == "unencrypted" else "receiver")

        if receiver == "unencrypted":
            assert unwrapped_keys(await manager.metrics.query(node.ip_addr)) == len(data_files)
            assert len(await log.grep("The data key of the file is stored unwrapped")) == len(data_files)
            # The sstables move on with their key.
            await _move_all_tablets(manager, ks, "t", node, sender)
            await check_received(sender, "sender")
            assert unwrapped_keys(await manager.metrics.query(sender.ip_addr)) == 0
