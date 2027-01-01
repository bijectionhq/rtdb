"""Fixture tests for the RTDB architecture ratchet."""

from pathlib import Path
import sys
import tempfile
import tomllib
import unittest
from unittest.mock import call, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import ideal
from meta_from_manifests import metadata
import production_features
import third_party


def package(dependencies=()):
    return {'dependencies': [dict(name=f'rtdb-{dst}', kind=kind, optional=True,
                                  target='cfg(unix)') for dst, kind in dependencies]}


def resolved_graph(dependencies):
    locked = tomllib.loads((ideal.REPO / 'Cargo.lock').read_text())['package']
    sources = {p['name']: p.get('source') for p in locked}
    packages, nodes = {}, []
    for name, deps in dependencies.items():
        declared = [dict(name=dep, kind=None) if isinstance(dep, str) else dep for dep in deps]
        packages[name] = dict(id=name, name=name, dependencies=declared, features={},
                              source=sources[name])
        nodes.append(dict(id=name, deps=[dict(pkg=dep['name'], dep_kinds=[dict(kind=dep['kind'])])
                                         for dep in declared]))
    workspace = {name: pkg for name, pkg in packages.items() if name in ideal.MAP}
    meta = dict(workspace_members=list(workspace), packages=list(packages.values()), resolve=dict(nodes=nodes))
    return workspace, meta


QUARANTINE = '## Logkeeper quarantine\n**Quarantined crates.** ' + ', '.join(f'`{name}`' for name in sorted(ideal.LOG_CONTRACT_QUARANTINE)) + '.'


class Architecture(unittest.TestCase):
    def test_unit_contract_takes_only_key_and_value_inputs(self):
        contract = 'rtdb-unit-contract'
        self.assertIn(contract, third_party.purity.PURE)
        inputs = {'rtdb-format-keys', 'rtdb-scalar', 'rtdb-storage-encoding', 'rtdb-value'}
        external = {'base64', 'serde', 'serde_json', 'thiserror', 'uuid'}
        self.assertEqual(ideal.UNIT_CONTRACT_INPUTS, inputs | external)
        for kind in ('normal', 'dev', 'build'):
            for name in ideal.MAP.keys() | ideal.SHARED_FOUNDATION | external:
                self.assertEqual(ideal.permits(contract, name, kind), kind == 'normal' and name in inputs | external, (kind, name))
        self.assertEqual(ideal.inversions({contract: {'dependencies': [dict(name='bytes', kind=None)]}}),
                         {('normal', contract, 'bytes')})
        packages = ideal.workspace(metadata(ideal.REPO))
        links = production_features.closure(packages, contract, root_features=('verus',))
        for name in inputs:
            self.assertIn((name, 'verus'), links.requests)
        self.assertFalse(any(name.startswith('arrow-') or (contract, name) in ideal.FORBIDDEN for name in links.reached))
        self.assertTrue(ideal.permits('rtdb-dr-export', contract, 'normal'))
        self.assertTrue(ideal.permits('rtdb-unit-store', contract, 'normal'))

    def test_unit_contract_rejects_storage_through_its_inputs(self):
        packages = {
            'rtdb-unit-contract': {'dependencies': [dict(name='rtdb-format-keys', kind=None)]},
            'rtdb-format-keys': {'dependencies': [dict(name='rtdb-store', kind=None)]},
            'rtdb-store': package(),
        }
        self.assertEqual(ideal.forbidden_edges(packages), {('normal', 'rtdb-unit-contract', 'rtdb-store')})

    def test_fold_contract_takes_only_values_and_history(self):
        contract = 'rtdb-fold-contract'
        self.assertEqual(ideal.MAP[contract], 'Index')
        self.assertIn(contract, ideal.LOG_CONTRACT_QUARANTINE)
        self.assertIn(contract, third_party.purity.PURE)
        self.assertTrue(ideal.permits('rtdb-fold-persisted', contract, 'normal'))
        inputs = {'rtdb-domain', 'rtdb-history', 'rtdb-storage-encoding', 'rtdb-value'}
        for kind in ('normal', 'dev', 'build'):
            for name in ideal.MAP.keys() | ideal.SHARED_FOUNDATION:
                self.assertEqual(ideal.permits(contract, name, kind), kind == 'normal' and name in inputs, (kind, name))
        packages = ideal.workspace(metadata(ideal.REPO))
        links = production_features.closure(packages, contract, root_features=('verus',))
        for name in inputs:
            self.assertIn((name, 'verus'), links.requests)
        self.assertFalse(any(name.startswith('arrow-') or (contract, name) in ideal.FORBIDDEN for name in links.reached))

    def test_fold_contract_excludes_execution_through_its_inputs(self):
        packages = {
            'rtdb-fold-contract': {'dependencies': [dict(name='rtdb-history', kind=None)]},
            'rtdb-history': {'dependencies': [dict(name='rtdb-unit-store', kind=None)]},
            'rtdb-unit-store': package(),
        }
        self.assertEqual(ideal.forbidden_edges(packages), {('normal', 'rtdb-fold-contract', 'rtdb-unit-store')})

    def test_language_evaluation_uses_identifiers_without_the_parser(self):
        packages = ideal.workspace(metadata(ideal.REPO))
        syntax = 'rtdb-sql-syntax'
        self.assertTrue(ideal.permits('rtdb-lang', syntax, 'normal'))
        self.assertFalse(ideal.permits('rtdb-ffi-core', 'rtdb-sql', 'normal'))
        self.assertFalse(ideal.permits('rtdb-ffi-core', 'rtdb-plan', 'normal'))
        evaluation = production_features.closure(packages, 'rtdb-lang', root_features=('eval', 'verus'))
        self.assertIn((syntax, 'verus'), evaluation.requests)
        self.assertNotIn((syntax, 'parser'), evaluation.requests)
        self.assertFalse(any(owner == syntax for owner, _ in evaluation.active))
        for root, features in [('rtdb-sql', ()), ('rtdb-ffi-core', ('sql',))]:
            self.assertIn((syntax, 'parser'), production_features.closure(packages, root, root_features=features).requests)

    def test_local_writer_uses_only_the_default_log_port(self):
        dep = dict(name='rtdb-log', kind=None, rename='journal', features=[])
        adapter = dict(dependencies=[dep])
        packages = {'rtdb-local-log': adapter, 'rtdb-log': package()}
        self.assertEqual(ideal.inversions(packages), set())
        self.assertEqual(ideal.port_feature_problems(packages), [])
        adapter['features'] = {'verus': ['journal/verus']}
        self.assertEqual(ideal.port_feature_problems(packages), [])
        adapter['features']['verus'].append('journal/test-support')
        self.assertTrue(ideal.port_feature_problems(packages))
        adapter['features'] = {'default': ['journal/verus']}
        self.assertTrue(ideal.port_feature_problems(packages))
        adapter['features'] = {'extra': ['journal?/memory']}
        self.assertTrue(ideal.port_feature_problems(packages))
        adapter['features'] = {}
        dep['features'].append('stream')
        self.assertTrue(ideal.port_feature_problems(packages))
        dep['kind'] = 'build'
        self.assertEqual(ideal.inversions(packages), {('build', 'rtdb-local-log', 'rtdb-log')})

    def test_log_stream_is_root_or_test_only(self):
        dep = dict(name='rtdb-log', kind=None, features=['stream'])
        for root in ('rtdb-host', 'rtdb-deploy'):
            self.assertEqual(ideal.port_feature_problems({root: dict(dependencies=[dep])}), [])
        library = dict(dependencies=[dep])
        self.assertTrue(ideal.port_feature_problems({'rtdb-cell-custody': library}))
        dep.update(kind='dev')
        self.assertFalse(ideal.port_feature_problems({'rtdb-cell-custody': library}))
        dep.update(kind=None, features=[], rename='journal')
        library['features'] = {'transport': ['journal?/stream']}
        self.assertTrue(ideal.port_feature_problems({'rtdb-cell-custody': library}))

    def test_replay_and_root_fixtures_use_the_log_port(self):
        for src in ('rtdb-fold-persisted', 'rtdb-reclaim-ledger', 'rtdb-tx'):
            for kind in ('normal', 'dev', 'build'):
                self.assertFalse(ideal.permits(src, 'rtdb-local-log', kind))
            self.assertTrue(ideal.permits(src, 'rtdb-log', 'dev'))

    def test_memory_engine_opens_the_local_log_only_through_its_normal_port(self):
        for kind in ('normal', 'dev', 'build'):
            self.assertEqual(ideal.permits('rtdb-engine-memory', 'rtdb-local-log', kind), kind == 'normal')
            for dst in ('logkeeper', 'logkeeper-local'):
                self.assertFalse(ideal.permits('rtdb-engine-memory', dst, kind))

    def test_memory_keepers_belong_only_to_log_test_support(self):
        dep = dict(name='logkeeper-testkit', kind=None, optional=True)
        features = {'test-support': ['dep:logkeeper-testkit']}
        packages = {'rtdb-log': dict(dependencies=[dep], features=features)}
        self.assertEqual(ideal.port_feature_problems(packages), [])
        dep['optional'] = False
        self.assertTrue(ideal.port_feature_problems(packages))
        dep['optional'] = True
        features['stream'] = ['dep:logkeeper-testkit']
        self.assertTrue(ideal.port_feature_problems(packages))

    def test_section_readers_forward_verus_only_to_active_relational_ports(self):
        dep = dict(name='rtdb-plan', kind=None, optional=True)
        features = {'persisted': ['dep:rtdb-plan'], 'verus': ['rtdb-plan?/verus']}
        packages = {'rtdb-query': dict(dependencies=[dep], features=features)}
        self.assertEqual(ideal.port_feature_problems(packages), [])
        features['verus'] = ['rtdb-plan/verus']
        self.assertTrue(ideal.port_feature_problems(packages))

    def test_collection_reads_standings_without_enabling_retention_storage(self):
        dep = dict(name='rtdb-writer-retention', kind=None, rename='retention', features=['standing'])
        features = {'verus': ['retention/verus']}
        packages = {'rtdb-erasure': dict(dependencies=[dep], features=features), 'rtdb-writer-retention': package()}
        self.assertEqual(ideal.inversions(packages), set())
        self.assertEqual(ideal.port_feature_problems(packages), [])
        features['host'] = ['retention?/storage']
        self.assertTrue(ideal.port_feature_problems(packages))
        features.clear()
        dep['features'].append('storage')
        self.assertTrue(ideal.port_feature_problems(packages))
        dep.update(kind='dev', features=['test-support'])
        self.assertEqual(ideal.inversions(packages), set())
        self.assertEqual(ideal.port_feature_problems(packages), [])
        dep['features'].append('storage')
        self.assertTrue(ideal.port_feature_problems(packages))
        self.assertFalse(ideal.permits('rtdb-erasure', 'rtdb-writer-retention', 'build'))

    def test_adapter_services_production_edges_reach_the_protocol_rule(self):
        packages = {name: package() for name in ideal.MAP}
        implementation_crates = ('cell-membership', 'keys', 'store', 'writer')
        packages['rtdb-adapter-services'] = package(
            [(dst, None) for dst in ('value', 'database', 'cell', 'cell-records', 'identity', *implementation_crates)]
            + [(dst, 'dev') for dst in implementation_crates]
        )
        self.assertEqual(ideal.inversions(packages), {
            ('normal', 'rtdb-adapter-services', f'rtdb-{dst}') for dst in implementation_crates
        })

    def test_the_scalar_leaf_takes_no_crate_of_the_workspace(self):
        packages = {name: package() for name in ideal.MAP}
        packages['rtdb-value'] = package([('scalar', None)])
        packages['rtdb-scalar'] = package([('value', None), ('budget', 'dev')])
        self.assertEqual(ideal.inversions(packages), {
            ('normal', 'rtdb-scalar', 'rtdb-value'), ('dev', 'rtdb-scalar', 'rtdb-budget'),
        })

    def test_role_boundaries_apply_to_optional_and_build_dependencies(self):
        packages = {name: package() for name in ideal.MAP}
        packages.update({
            'rtdb-adapter-services': package([('session', None), ('cell', None), ('native-api', None),
                                            ('plan', None), ('writer', 'build')]),
            'rtdb-erasure': package([('writer', None)]),
            'rtdb-query': package([('plan', None), ('sql', None)]),
            'rtdb-resolve': package([('sql', None), ('tx', None)]),
            'rtdb-fold-core': package([('store', None)]),
            'rtdb-session': package([('cell', None)]),
            'rtdb-sql': package([('plan', None), ('query', None)]),
            'rtdb-tx': package([('eval', None), ('plan', None)]),
        })
        self.assertEqual(ideal.inversions(packages), {
            ('normal', 'rtdb-adapter-services', 'rtdb-native-api'),
            ('normal', 'rtdb-adapter-services', 'rtdb-plan'),
            ('build', 'rtdb-adapter-services', 'rtdb-writer'),
            ('normal', 'rtdb-erasure', 'rtdb-writer'),
            ('normal', 'rtdb-query', 'rtdb-sql'),
            ('normal', 'rtdb-fold-core', 'rtdb-store'),
            ('normal', 'rtdb-session', 'rtdb-cell'),
            ('normal', 'rtdb-sql', 'rtdb-query'),
            ('normal', 'rtdb-tx', 'rtdb-eval'),
            ('normal', 'rtdb-tx', 'rtdb-plan'),
        })

    def test_charged_dispatch_is_separate_from_services_and_served_positions(self):
        for name in ('adapter-server', 'adapter-services', 'served'):
            self.assertIn(f'rtdb-{name}', third_party.purity.DECIDING)
        self.assertFalse(ideal.permits('rtdb-log', 'rtdb-served', 'normal'))
        self.assertTrue(ideal.permits('rtdb-served', 'rtdb-log', 'normal'))
        self.assertTrue(ideal.permits('rtdb-adapter-services', 'rtdb-adapter-server', 'normal'))
        for target in ('database', 'session', 'adapter-services', 'adapter-feeds', 'cell'):
            self.assertFalse(ideal.permits('rtdb-adapter-server', f'rtdb-{target}', 'normal'))

    def test_graph_iter_layers_match_the_architecture(self):
        self.assertEqual(ideal.check_doc(ideal.TARGET.read_text(), ideal.read_allow(ideal.ALLOW)), [])
        self.assertEqual(ideal.MAP['rtdb-database'], 'Database serving')
        self.assertIn('rtdb-recovery-proof', third_party.purity.PURE)
        self.assertFalse(ideal.permits('rtdb-fold-persisted', 'rtdb-file-rewrite', 'dev'))
        self.assertFalse(ideal.permits('rtdb-fold-persisted', 'rtdb-file-rewrite', 'normal'))
        self.assertNotIn('rtdb-file-rewrite', third_party.purity.PURE)
        self.assertIn('rtdb-file-rewrite', third_party.purity.DECIDING)
        self.assertEqual(ideal.MAP['rtdb-telemetry'], 'Provider leaves')
        self.assertTrue(ideal.permits('rtdb-host', 'rtdb-telemetry', 'normal'))
        self.assertFalse(ideal.permits('rtdb-cell', 'rtdb-telemetry', 'normal'))
        self.assertFalse(ideal.permits('rtdb-query', 'rtdb-file-rewrite', 'normal'))
        for owner in ('rtdb-cell', 'rtdb-session'):
            self.assertTrue(ideal.points_upward('rtdb-database', owner))
            self.assertTrue(ideal.permits(owner, 'rtdb-database', 'normal'))
        self.assertEqual(ideal.MAP['rtdb-adapter-api'], 'Protocols')
        self.assertEqual(ideal.MAP['rtdb-adapter-server'], 'Protocols')
        self.assertEqual(ideal.MAP['rtdb-grpc'], 'Protocols')
        self.assertTrue(ideal.permits('rtdb-deploy', 'rtdb-deploy-config', 'normal'))
        self.assertTrue(ideal.permits('rtdb-deploy', 'rtdb-host-config', 'normal'))
        self.assertTrue(ideal.permits('rtdb-host', 'rtdb-host-config', 'normal'))
        self.assertFalse(ideal.permits('rtdb-deploy', 'rtdb-host', 'normal'))
        self.assertIn(('rtdb-deploy', 'rtdb-host'), ideal.FORBIDDEN)
        self.assertFalse(ideal.permits('rtdb-deploy-config', 'rtdb-s3', 'normal'))
        self.assertIn('rtdb-grpc', third_party.purity.DECIDING)
        for owner in ('rtdb-grpc', 'rtdb-query', 'rtdb-log'):
            self.assertTrue(ideal.permits(owner, 'rtdb-domain', 'normal'))
            self.assertFalse(ideal.permits(owner, 'rtdb-reclaim', 'normal'))
        self.assertTrue(ideal.permits('rtdb-cell', 'rtdb-net', 'normal'))
        self.assertFalse(ideal.permits('rtdb-cell', 'rtdb-session', 'normal'))

    def test_only_flight_fronts_activate_funded_carriage(self):
        packages = ideal.workspace(metadata(ideal.REPO))
        grpc = 'rtdb-grpc'
        for root, features in [(grpc, ('verus',)), ('rtdb-adapter-services', ()), ('rtdb-host', ('servers',))]:
            links = production_features.closure(packages, root, root_features=features)
            self.assertNotIn((grpc, 'flight'), links.requests)
            self.assertNotIn((grpc, 'rtdb-arrow-ipc'), links.active)
            self.assertNotIn((grpc, 'rtdb-columnar'), links.active)
        for root in ('rtdb-native-api', 'rtdb-flight-sql'):
            links = production_features.closure(packages, root, root_features=())
            self.assertIn((grpc, 'flight'), links.requests)
        flight = production_features.closure(packages, grpc, root_features=('flight', 'verus'))
        for dep in ('rtdb-ipc', 'rtdb-columnar', 'rtdb-storage-encoding'):
            self.assertIn((dep, 'verus'), flight.requests)
        for dep in ideal.MODULE_INPUTS[grpc]['flight'].split():
            if dep in ideal.MAP:
                self.assertIn(ideal.MAP[dep], ideal.PASSIVE)

    def test_adapter_services_cannot_request_flight_through_an_alias_or_forwarding(self):
        dep = dict(name='rtdb-grpc', rename='listener', kind=None, features=['flight'])
        services = dict(dependencies=[dep])
        for owner in ('rtdb-native-api', 'rtdb-flight-sql'):
            self.assertEqual(ideal.port_feature_problems({owner: services}), [])
        packages = {'rtdb-adapter-services': services}
        self.assertTrue(ideal.port_feature_problems(packages))
        dep['features'] = []
        services['features'] = {'verus': ['listener/verus']}
        self.assertEqual(ideal.port_feature_problems(packages), [])
        services['features']['extra'] = ['listener?/flight']
        self.assertTrue(ideal.port_feature_problems(packages))

    def test_captured_reads_remain_deciding_and_behind_database_serving(self):
        feeds = 'rtdb-adapter-feeds'
        self.assertEqual(ideal.MAP[feeds], 'Database serving')
        self.assertIn(feeds, third_party.purity.DECIDING)
        self.assertIn(feeds, ideal.LOG_CONTRACT_QUARANTINE)
        self.assertTrue(ideal.permits(feeds, 'rtdb-query', 'normal'))
        self.assertFalse(ideal.permits(feeds, 'rtdb-database', 'normal'))
        self.assertTrue(ideal.permits('rtdb-database', 'rtdb-query', 'normal'))
        self.assertFalse(ideal.permits('rtdb-identity-aws', 'rtdb-s3', 'normal'))
        self.assertFalse(ideal.permits('rtdb-s3', 'rtdb-identity', 'normal'))
        self.assertFalse(ideal.permits('rtdb-s3', 'rtdb-identity-records', 'normal'))
        self.assertFalse(ideal.permits('rtdb-trust', 'rtdb-net', 'normal'))
        self.assertTrue(ideal.permits(feeds, 'rtdb-query', 'normal'))
        for consumer in ('database', 'session', 'cell', 'adapter-services', 'native-api'):
            self.assertTrue(ideal.permits(f'rtdb-{consumer}', feeds, 'normal'))
        for contract in ('client', 'adapter-api', 'tx-contract'):
            self.assertFalse(ideal.permits(f'rtdb-{contract}', feeds, 'normal'))

    def test_cell_crates_depend_toward_records(self):
        contracts = {
            'cell-records': set(),
            'cell-registers': {'cell-records'},
            'cell-membership': {'cell-records', 'cell-registers'},
            'cell-ingress': {'cell-records'},
            'cell-custody': {'cell-membership', 'cell-registers'},
            'cell': {'cell-records', 'cell-registers', 'cell-membership'},
        }
        for owner, leaves in contracts.items():
            for leaf in contracts.keys() - {owner}:
                with self.subTest(owner=owner, leaf=leaf):
                    self.assertEqual(ideal.permits(f'rtdb-{owner}', f'rtdb-{leaf}', 'normal'), leaf in leaves)

    def test_production_does_not_inherit_test_dependencies(self):
        for src, dst in (('flight-sql', 'adapter-feeds'), ('resolve', 'keys')):
            self.assertFalse(ideal.permits(f'rtdb-{src}', f'rtdb-{dst}', 'normal'))
            self.assertTrue(ideal.permits(f'rtdb-{src}', f'rtdb-{dst}', 'dev'))

    def test_roots_and_leaves_have_incoming_restrictions(self):
        for name in ('deploy', 'deploy-config', 'host', 'iam'):
            self.assertTrue(ideal.permits('rtdb-cli', f'rtdb-{name}', 'normal'), name)
        for name in ('adapter-api', 'adapter-server', 'cell', 'cell-records', 'engine', 'identity', 'net', 'wire'):
            self.assertFalse(ideal.permits('rtdb-cli', f'rtdb-{name}', 'normal'), name)
        self.assertTrue(ideal.permits('rtdb-acceptance', 'rtdb-host', 'dev'))
        self.assertFalse(ideal.permits('rtdb-pgwire', 'rtdb-host', 'dev'))
        self.assertFalse(ideal.permits('rtdb-reclaim', 'rtdb-store-fs', 'dev'))
        self.assertTrue(ideal.permits('rtdb-cell', 'rtdb-keys-fs', 'dev'))
        self.assertFalse(ideal.permits('rtdb-cell', 'rtdb-keys-fs', 'normal'))
        self.assertFalse(ideal.permits('rtdb-keys', 'rtdb-keys-fs', 'dev'))

    def test_the_two_storage_side_bands_are_level_and_name_every_edge_between_them(self):
        self.assertEqual(ideal.BAND_RANK['Transport and security'], ideal.BAND_RANK['Storage and log'])
        self.assertFalse(ideal.permits('rtdb-identity', 'rtdb-store', 'normal'))
        for src, dst in (('identity-records', 'store'), ('identity', 'identity-records'), ('identity-aws', 'blob')):
            self.assertTrue(ideal.permits(f'rtdb-{src}', f'rtdb-{dst}', 'normal'), f'{src} -> {dst}')
        for src, dst in (('unit-store', 'trust'), ('log', 'trust'), ('trust', 'keys'), ('auth', 'store'), ('trust', 'auth')):
            self.assertFalse(ideal.permits(f'rtdb-{src}', f'rtdb-{dst}', 'normal'), f'{src} -> {dst}')

    def test_no_artifact_depends_on_another(self):
        for src in ideal.BANDS['Artifacts'].split():
            for dst in ideal.BANDS['Artifacts'].split():
                self.assertFalse(ideal.permits(f'rtdb-{src}', f'rtdb-{dst}', 'normal'), f'{src} -> {dst}')

    def test_the_parent_snapshot_does_not_depend_on_unit_retention(self):
        self.assertTrue(ideal.permits('rtdb-unit-store', 'rtdb-lineage', 'normal'))
        self.assertFalse(ideal.permits('rtdb-lineage', 'rtdb-unit-store', 'normal'))
        self.assertFalse(ideal.permits('rtdb-lineage', 'rtdb-reclaim', 'normal'))

    def test_reclaim_sits_below_what_acts_on_its_verdicts(self):
        for name in ('keys', 'unit-store', 'reclaim-ledger'):
            self.assertTrue(ideal.permits(f'rtdb-{name}', 'rtdb-reclaim', 'normal'), name)
            self.assertFalse(ideal.permits('rtdb-reclaim', f'rtdb-{name}', 'normal'), name)

    def test_a_contract_is_above_foundation_and_the_query_engine_never_takes_the_write_path(self):
        for name in ideal.BANDS['Data models and wire contracts'].split():
            self.assertFalse(ideal.permits('rtdb-value', f'rtdb-{name}', 'normal'), name)
            self.assertEqual(ideal.permits('rtdb-session', f'rtdb-{name}', 'normal'), name not in ideal.EXCLUSIVE, name)
        for src in ideal.BANDS['Query engine'].split():
            for dst in ideal.BANDS['Write path'].split():
                self.assertFalse(ideal.permits(f'rtdb-{src}', f'rtdb-{dst}', 'normal'), f'{src} -> {dst}')
        self.assertTrue(ideal.permits('rtdb-resolve', 'rtdb-tx', 'normal'))
        self.assertFalse(ideal.permits('rtdb-resolve', 'rtdb-writer', 'normal'))

    def test_a_contract_and_an_index_take_the_read_contract_and_never_the_query_engine(self):
        self.assertEqual(ideal.MAP['rtdb-read'], 'Data models and wire contracts')
        self.assertEqual(ideal.MAP['rtdb-query'], 'Query engine')
        self.assertFalse(ideal.permits('rtdb-read', 'rtdb-query', 'normal'))
        for name in ('client-api', 'erase-ledger', 'fold-persisted', 'erasure', 'cell-records', 'adapter-api', 'client'):
            self.assertTrue(ideal.permits(f'rtdb-{name}', 'rtdb-read', 'normal'), name)
            self.assertFalse(ideal.permits(f'rtdb-{name}', 'rtdb-query', 'normal'), name)
        for name in ('tx', 'writer', 'database', 'embedded', 'adapter-services'):
            self.assertTrue(ideal.permits(f'rtdb-{name}', 'rtdb-query', 'normal'), name)
        for name in ('sql', 'query-scan'):
            self.assertFalse(ideal.permits(f'rtdb-{name}', 'rtdb-query', 'normal'), name)

    def test_postgresql_codec_only_uses_foundation_and_value_libraries(self):
        inputs = set(ideal.MODULE_INPUTS['rtdb-pgwire']['codec'].split())
        for name in inputs & ideal.MAP.keys():
            self.assertEqual(ideal.MAP[name], 'Foundation')
        packages = ideal.workspace(metadata(ideal.REPO))
        links = production_features.closure(packages, 'rtdb-pgwire', root_features=('verus',))
        for name in ('budget', 'columnar', 'ipc', 'scalar', 'storage-encoding', 'value'):
            self.assertIn((f'rtdb-{name}', 'verus'), links.requests)

    def test_scoped_log_adapter_needs_no_register_store_or_identity(self):
        self.assertFalse(ideal.permits('rtdb-log', 'rtdb-store', 'normal'))
        self.assertFalse(ideal.permits('rtdb-log', 'rtdb-blob', 'normal'))
        self.assertFalse(ideal.permits('rtdb-store', 'rtdb-log', 'normal'))
        self.assertFalse(ideal.permits('rtdb-log', 'rtdb-identity', 'normal'))
        self.assertFalse(ideal.permits('rtdb-identity', 'rtdb-log', 'normal'))

    def test_operator_client_uses_the_wire_contract_without_server_ports(self):
        for name in ('cell-records', 'cell-registers', 'grpc-transport', 'identity', 'net', 'wire'):
            self.assertTrue(ideal.permits('rtdb-operator-client', f'rtdb-{name}', 'normal'), name)
        for name in ('adapter-api', 'auth', 'cell', 'database', 'grpc', 'session'):
            self.assertFalse(ideal.permits('rtdb-operator-client', f'rtdb-{name}', 'normal'), name)
        for kind in (None, 'build', 'dev'):
            packages = {'rtdb-operator-client': package([('cell', kind)]), 'rtdb-cell': package()}
            self.assertEqual(ideal.forbidden_edges(packages), {(kind or 'normal', 'rtdb-operator-client', 'rtdb-cell')})

    def test_the_hosted_client_and_the_embedded_database_share_the_interface_alone(self):
        for name in ('rtdb-client-api', 'rtdb-adapter-api', 'rtdb-identity', 'rtdb-trust', 'rtdb-wire'):
            self.assertTrue(ideal.permits('rtdb-client', name, 'normal'), name)
        for name in ('rtdb-session', 'rtdb-database', 'rtdb-cell', 'rtdb-embedded'):
            self.assertFalse(ideal.permits('rtdb-client', name, 'normal'), name)
        self.assertTrue(ideal.permits('rtdb-embedded', 'rtdb-client-api', 'normal'))
        for name in ('rtdb-embedded', 'rtdb-ffi'):
            self.assertFalse(ideal.permits(name, 'rtdb-client', 'normal'), name)

    def test_wire_values_are_below_storage_encoding(self):
        for kind in ('normal', 'build', 'dev'):
            for target in ideal.MAP:
                self.assertEqual(ideal.permits('rtdb-value', target, kind),
                                 kind == 'normal' and target in {'rtdb-scalar', 'rtdb-codec-derive'}, (target, kind))
                self.assertEqual(ideal.permits('rtdb-storage-encoding', target, kind),
                                 kind == 'normal' and target in {'rtdb-value', 'rtdb-scalar'}, (target, kind))
        self.assertEqual(ideal.check_value_surface('pub mod model; pub mod database; // mod coord;'), [])
        for module in ('order', 'calendar', 'column_type', 'coercion', 'numeric_list', 'zone'):
            self.assertEqual(ideal.check_value_surface(f'pub mod {module};'), [f'rtdb-value declares internal {module}'])
        self.assertEqual(len(ideal.check_value_surface('mod place; pub mod page_layout; pub const MAX_ANSWER_ROWS: u32 = 1;')), 3)

    def test_client_api_only_takes_contracts_and_evidence(self):
        facade = 'rtdb-client-api'
        self.assertEqual(ideal.MAP[facade], 'Data models and wire contracts')
        for name in ('domain', 'frame-evidence', 'history', 'index', 'storage-encoding', 'read', 'value'):
            self.assertTrue(ideal.permits(facade, f'rtdb-{name}', 'normal'), name)
        for kind in ('normal', 'build', 'dev'):
            for name in ('budget', 'plan', 'query', 'sql', 'store', 'database',
                         'writer', 'client', 'wire'):
                self.assertFalse(ideal.permits(facade, f'rtdb-{name}', kind), (name, kind))
        for name in ('read', 'query', 'sql', 'sql-indexes', 'session', 'store', 'adapter-api'):
            self.assertFalse(ideal.permits(f'rtdb-{name}', facade, 'normal'), name)

    def test_coverage_guidance_is_only_for_tests(self):
        for name in ('host', 'embedded', 'sim', 'ffi'):
            self.assertTrue(ideal.permits(f'rtdb-{name}', 'rtdb-guidance', 'dev'))
            self.assertFalse(ideal.permits(f'rtdb-{name}', 'rtdb-guidance', 'normal'))

    def test_only_the_directory_adapter_opens_local_logkeeper(self):
        packages = {name: package() for name in ideal.MAP}
        packages['rtdb-embedded'] = package([
            ('effects', 'dev'), ('frame-evidence', None), ('history', None), ('scalar', None), ('local-log', None), ('query', None), ('read', None), ('tx', None), ('value', None),
            ('log', None),
            ('tx', 'dev'),
        ])
        packages['rtdb-embedded']['dependencies'].append(dict(name='logkeeper-local', kind=None))
        packages['rtdb-local-log'] = package([('effects', None), ('frame-evidence', None), ('value', None), ('tx', None)])
        for name in ('logkeeper', 'logkeeper-contract', 'logkeeper-local', 'logkeeper-durable', 'logkeeper-keeper'):
            packages['rtdb-local-log']['dependencies'].append(dict(name=name, kind=None))
        for src in ('rtdb-embedded', 'rtdb-local-log'):
            packages[src]['dependencies'].append(dict(name='logkeeper-keeper', kind='dev'))
        for name in ('bijection-effects', 'keyhome', 'logkeeper-primitives', 'tokio'):
            packages['rtdb-local-log']['dependencies'].append(dict(name=name, kind=None))
        packages['rtdb-local-log']['dependencies'].append(dict(
            name='unlisted', kind=None, source='git+https://github.com/bijectionhq/logkeeper.git?rev=0'))
        packages['rtdb-conformance'] = package([('embedded', None)])
        packages['rtdb-ffi'] = package([('embedded', None), ('embedded', 'dev'), ('deploy', None)])
        packages['rtdb-cli'] = package([('embedded', None)])
        packages['rtdb-host'] = package([('embedded', 'dev'), ('embedded', 'build')])
        self.assertEqual(ideal.inversions(packages), {
            ('normal', 'rtdb-local-log', 'rtdb-frame-evidence'),
            ('normal', 'rtdb-local-log', 'logkeeper-contract'),
            ('normal', 'rtdb-local-log', 'logkeeper-durable'),
            ('normal', 'rtdb-local-log', 'logkeeper-primitives'),
            ('dev', 'rtdb-embedded', 'rtdb-tx'),
            ('normal', 'rtdb-embedded', 'logkeeper-local'),
            ('normal', 'rtdb-local-log', 'rtdb-tx'),
            ('normal', 'rtdb-local-log', 'logkeeper-keeper'),
            ('dev', 'rtdb-local-log', 'logkeeper-keeper'),
            ('dev', 'rtdb-embedded', 'logkeeper-keeper'),
            ('normal', 'rtdb-local-log', 'keyhome'),
            ('normal', 'rtdb-local-log', 'unlisted'),
            ('build', 'rtdb-host', 'rtdb-embedded'),
            ('normal', 'rtdb-conformance', 'rtdb-embedded'),
            ('normal', 'rtdb-ffi', 'rtdb-embedded'),
            ('dev', 'rtdb-ffi', 'rtdb-embedded'),
            ('normal', 'rtdb-ffi', 'rtdb-deploy'),
            ('normal', 'rtdb-cli', 'rtdb-embedded'),
        })

    def test_embedded_uses_the_shared_transaction_fold(self):
        for name in ('tx', 'query', 'adapter-feeds', 'fold-core', 'fold-persisted'):
            self.assertTrue(ideal.permits('rtdb-embedded', f'rtdb-{name}', 'normal'))
        self.assertTrue(ideal.permits('rtdb-embedded', 'rtdb-conformance', 'dev'))
        self.assertTrue(ideal.permits('rtdb-embedded', 'rtdb-history', 'dev'))
        for consumer in ('host', 'sim'):
            self.assertTrue(ideal.permits(f'rtdb-{consumer}', 'rtdb-embedded', 'dev'))

    def test_the_simulation_facade_links_the_embedded_database_and_no_server(self):
        for name in ('client-api', 'effects', 'embedded', 'storage-encoding', 'read', 'value'):
            self.assertTrue(ideal.permits('rtdb-sim', f'rtdb-{name}', 'normal'), name)
        for name in ('host', 'cell', 'tx', 'log', 'keys', 'blob', 'adapter-server', 'history'):
            self.assertFalse(ideal.permits('rtdb-sim', f'rtdb-{name}', 'normal'), name)
            self.assertTrue(ideal.permits('rtdb-sim', f'rtdb-{name}', 'dev'), name)
        for kind in ('normal', 'dev'):
            self.assertTrue(ideal.permits('rtdb-sim', 'rtdb-embedded', kind))
        self.assertFalse(ideal.permits('rtdb-sim', 'rtdb-embedded', 'build'))
        for name in ('rtdb-cli', 'rtdb-ffi', 'rtdb-host'):
            self.assertFalse(ideal.permits(name, 'rtdb-sim', 'normal'), name)

    def test_conformance_only_drives_the_public_contract_from_internal_tests(self):
        harness = 'rtdb-conformance'
        self.assertEqual(ideal.check_conformance_manifest({'package': {'publish': False}}), [])
        for package in ({}, {'publish': True}, {'publish': {'workspace': True}}):
            self.assertTrue(ideal.check_conformance_manifest({'package': package}))
        self.assertTrue(ideal.outright_reason(('normal', 'rtdb-client', harness)))
        self.assertTrue(ideal.outright_reason(('dev', harness, 'rtdb-index')))
        for kind in ('normal', 'dev', 'build'):
            for name in sorted(ideal.MAP):
                self.assertEqual(ideal.permits(harness, name, kind),
                                 kind == 'normal' and name in {'rtdb-client-api', 'rtdb-schema', 'rtdb-value'}, (name, kind))
                self.assertEqual(ideal.permits(name, harness, kind),
                                 kind == 'dev' and name in {'rtdb-acceptance', 'rtdb-embedded', 'rtdb-testkit'}, (name, kind))
            self.assertEqual(ideal.permits('rtdb-acceptance', 'rtdb-client-api', kind), kind == 'dev')
            self.assertEqual(ideal.permits('rtdb-embedded', 'rtdb-index', kind), kind == 'normal')

    def test_another_repository_reaches_the_storage_model_through_the_facade(self):
        target = '## Internal crates\n**Internal to RTDB.** ' + ', '.join(f'`{name}`' for name in sorted(ideal.INTERNAL)) + '.'
        self.assertEqual(ideal.check_internal(target, '# comment\nrtdb-client-api\tanother\tpinned'), [])
        for name in ('bounds', 'budget', 'changes', 'conformance', 'frame-evidence', 'history', 'series', 'storage-encoding', 'submit', 'typed-index', 'read', 'typed-plan'):
            self.assertEqual(len(ideal.check_internal(target, f'rtdb-{name}\tanother\tpinned')), 1, name)
        self.assertEqual(len(ideal.check_internal('', '')), len(ideal.INTERNAL))

    def test_the_c_library_is_a_leaf_that_takes_no_server_crate(self):
        for name in sorted(ideal.MAP.keys() - {'rtdb-ffi'}):
            for kind in ('normal', 'build', 'dev'):
                self.assertFalse(ideal.permits(name, 'rtdb-ffi', kind), f'{kind} {name} -> rtdb-ffi')
        for name in ('embedded', 'adapter-api', 'client-api', 'engine', 'engine-memory', 'session', 'trust', 'value'):
            self.assertTrue(ideal.permits('rtdb-ffi-core', f'rtdb-{name}', 'normal'), name)
            self.assertFalse(ideal.permits('rtdb-ffi', f'rtdb-{name}', 'normal'), name)
        for artifact in ('rtdb-ffi', 'rtdb-ffi-ephemeral', 'rtdb-ffi-sql'):
            self.assertTrue(ideal.permits(artifact, 'rtdb-ffi-core', 'normal'))
        self.assertTrue(ideal.permits('rtdb-engine-memory', 'rtdb-engine', 'normal'))
        self.assertFalse(ideal.permits('rtdb-engine', 'rtdb-engine-memory', 'dev'))
        for name in ('adapter-server', 'auth', 'cell', 'database', 'deploy', 'flight-sql', 'grpc', 'host', 'native-api', 'net', 'pgwire', 's3',
                     'query'):
            for kind in ('normal', 'build'):
                self.assertFalse(ideal.permits('rtdb-ffi', f'rtdb-{name}', kind), f'{kind} rtdb-ffi -> rtdb-{name}')

    def test_no_contract_and_no_client_reaches_the_index_of_a_typed_table(self):
        for name in ('client-api', 'client', 'changes', 'submit', 'tx-contract', 'read', 'embedded', 'plan'):
            for kind in ('normal', 'build'):
                self.assertFalse(ideal.permits(f'rtdb-{name}', 'rtdb-typed-index', kind), f'{kind} {name}')
        for name in ('adapter-feeds', 'erasure', 'fold-persisted', 'maintenance', 'query', 'tx', 'writer'):
            self.assertTrue(ideal.permits(f'rtdb-{name}', 'rtdb-typed-index', 'normal'), name)

    def test_only_host_integration_tests_need_the_ledger_directly(self):
        for kind in ('normal', 'build', 'dev'):
            self.assertEqual(ideal.permits('rtdb-host', 'rtdb-erase-ledger', kind), kind == 'dev')

    def test_physical_log_facade_is_forbidden_in_production_and_tests(self):
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            packages = {}
            for name, text in {
                'log': 'pub mod physical;',
                'cell': 'use rtdb_log::{Admin, physical as raw};',
                'writer': '// rtdb_log::physical\nconst NAME: &str = "rtdb_log::physical";',
                'host': 'use rtdb_log::physical as raw;',
                'erasure': 'mod release_evidence;',
                'history': 'use rtdb_log::physical::Lsn;',
            }.items():
                source = repo / name / ('tests/held.rs' if name == 'host' else 'src/lib.rs')
                source.parent.mkdir(parents=True)
                source.write_text(text)
                packages[f'rtdb-{name}'] = dict(manifest_path=str(repo / name / 'Cargo.toml'))
            found = ideal.module_uses(packages, repo)
        self.assertEqual(found, {
            ('module', 'log/src/lib.rs', 'rtdb-log::physical'),
            ('module', 'cell/src/lib.rs', 'rtdb-log::physical'),
            ('module', 'host/tests/held.rs', 'rtdb-log::physical'),
            ('module', 'history/src/lib.rs', 'rtdb-log::physical'),
        })
        self.assertEqual({ideal.outright_reason(entry) for entry in found}, {ideal.MODULE_REASON})

    def test_internal_modules_cannot_borrow_their_owners_dependencies(self):
        cases = {
            ('query', 'operators'): ['rtdb-blob', 'rtdb-catalog', 'rtdb-query-scan', 'rtdb-unit-store'],
            ('cell-records', 'head_look'): ['rtdb-register-schema'],
            ('cell-records', 'seal_history'): ['rtdb-domain', 'rtdb-history', 'rtdb-store'],
            ('pgwire', 'codec'): ['rtdb-net', 'rtdb-session', 'rtdb-scratch', 'tokio'],
            ('grpc', 'flight'): ['rtdb-auth', 'rtdb-database', 'rtdb-grpc-transport', 'rtdb-net'],
            ('sql-syntax', 'ident'): ['rtdb-budget', 'rtdb-schema-vocab', 'rtdb-value', 'stacker'],
            ('embedded', 'journal/contract'): ['rtdb-value'],
            ('writer', 'record_payload'): ['rtdb-blob', 'rtdb-unit-store'],
            ('writer', 'restore_plan'): ['rtdb-effects', 'tokio'],
            ('writer', 'flush_cut'): ['rtdb-blob', 'rtdb-tx'],
            ('cell', 'cell_bridge'): ['rtdb-store', 'rtdb-unit-store', 'rtdb-writer'],
            ('deploy', 'aws_dr'): ['rtdb-keys', 'rtdb-dr-recovery'],
        }
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            packages, expected = {}, set()
            for (owner, folder), names in cases.items():
                crate = repo / owner
                key = f'rtdb-{owner}'
                pkg = packages.setdefault(key, dict(manifest_path=str(crate / 'Cargo.toml'), dependencies=[]))
                file = crate / 'src' / folder / 'mod.rs'
                file.parent.mkdir(parents=True)
                code = 'mod tests { use super::*; }\nuse crate::pipeline;\n'
                expected.add(('module', file.relative_to(repo).as_posix(), key))
                for name in names:
                    alias = name.replace('-', '_') + '_port'
                    pkg['dependencies'].append(dict(name=name, rename=alias, kind='dev'))
                    code += f'use {alias}::Port;\n'
                    expected.add(('module', file.relative_to(repo).as_posix(), name))
                file.write_text(code)
            leaf = repo / 'writer/src/restore_plan/step.rs'
            leaf.write_text('use super::order_step;\nmod tests { use super::*; }')
            self.assertEqual(ideal.module_uses(packages, repo), expected)
            leaf.write_text('use super::super::pipeline;')
            expected.add(('module', 'writer/src/restore_plan/step.rs', 'rtdb-writer'))
            self.assertEqual(ideal.module_uses(packages, repo), expected)

    def test_only_a_dev_self_dependency_is_exempt_from_the_layer_rules(self):
        packages = {name: package() for name in ideal.MAP}
        packages['rtdb-host'] = package([('host', 'dev'), ('host', 'build'), ('host', None), ('cli', 'dev'), ('deploy', 'dev')])
        packages['rtdb-session'] = package([('session', 'dev'), ('cell', 'dev'), ('cell', None)])
        self.assertEqual(ideal.inversions(packages), {
            ('build', 'rtdb-host', 'rtdb-host'),
            ('normal', 'rtdb-host', 'rtdb-host'),
            ('dev', 'rtdb-host', 'rtdb-cli'),
            ('dev', 'rtdb-host', 'rtdb-deploy'),
            ('normal', 'rtdb-session', 'rtdb-cell'),
        })
        self.assertFalse(ideal.permits('rtdb-host', 'rtdb-host', 'dev'))

    def test_upward_edges_require_an_exception_even_when_named_in_uses(self):
        packages = {name: package() for name in ideal.MAP}
        packages['rtdb-eval'] = package([('tx', None), ('tx', 'build'), ('tx', 'dev')])
        allowed = {('normal', 'rtdb-eval', 'rtdb-tx'): ('cut-query', 'Move evaluation.')}
        with patch.dict(ideal.USES, eval={'tx'}):
            found = ideal.inversions(packages)
        self.assertEqual(ideal.check(packages, found, allowed), [
            'forbidden build rtdb-eval -> rtdb-tx',
            'forbidden dev rtdb-eval -> rtdb-tx',
        ])
        self.assertFalse(ideal.permits('rtdb-eval', 'rtdb-session', 'dev'))
        self.assertFalse(ideal.permits('rtdb-eval', 'rtdb-session', 'normal'))

    def test_ratchet_rejects_unknown_crates_new_edges_and_stale_entries(self):
        packages = {name: package() for name in ideal.MAP}
        packages['rtdb-new'] = package()
        allowed = {('normal', 'rtdb-query', 'rtdb-sql'): ('cut-query', 'Move binding.')}
        found = set(allowed) | {('build', 'rtdb-query', 'rtdb-sql')}
        self.assertEqual(ideal.check(packages, found, allowed), [
            'unmapped crate rtdb-new: assign it a layer in ideal.py',
            'forbidden build rtdb-query -> rtdb-sql',
        ])
        del packages['rtdb-new']
        self.assertEqual(ideal.check(packages, set(), allowed), [
            'normal rtdb-query -> rtdb-sql is no longer a violation: remove it from the target and inversions.allow',
        ])

    def test_lock_edges_include_dev_self_dependencies_and_use_package_names(self):
        packages = {'rtdb-cell': {'version': '0.1.0', 'dependencies': [
            dict(name='rtdb-cell', kind='dev'),
            dict(name='sha2', rename='digest', kind=None),
            dict(name='sha2', kind='build'),
        ]}}
        cell = dict(name='rtdb-cell', version='0.1.0', dependencies=['rtdb-cell', 'sha2 0.10.9'])
        locked = [cell, dict(name='sha2', version='0.10.9', source='registry+index', dependencies=['digest'])]
        self.assertEqual(ideal.check_lock_edges(packages, locked), [])
        cell['dependencies'] = ['sha2 0.10.9', 'tempfile']
        self.assertEqual(ideal.check_lock_edges(packages, locked), [
            'Cargo.lock lacks rtdb-cell -> rtdb-cell',
            'Cargo.lock retains undeclared rtdb-cell -> tempfile',
        ])

    def test_lock_edges_report_missing_and_removed_members(self):
        self.assertEqual(ideal.check_lock_edges({'rtdb-store': package()}, [dict(name='rtdb-old', version='0.1.0')]), [
            'Cargo.lock lacks workspace package rtdb-store',
            'Cargo.lock retains removed workspace package rtdb-old',
        ])

    def test_lock_checks_inherited_and_explicit_member_versions(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'Cargo.toml').write_text(
                '[workspace]\nmembers = ["reader"]\n[workspace.package]\nversion = "0.2.0"\n'
                '[package]\nname = "writer"\nversion = "0.1.0+local"\n'
            )
            (root / 'reader').mkdir()
            (root / 'reader/Cargo.toml').write_text('[package]\nname = "reader"\nversion.workspace = true\n')
            packages = ideal.workspace(metadata(root))
        locked = [dict(name='reader', version='0.1.0'), dict(name='writer', version='0.1.0')]
        self.assertEqual(ideal.check_lock_edges(packages, locked), [
            'Cargo.lock lists reader 0.1.0, expected 0.2.0',
            'Cargo.lock lists writer 0.1.0, expected 0.1.0+local',
        ])
        locked[0]['version'] = '0.2.0'
        locked[1]['version'] = '0.1.0+local'
        self.assertEqual(ideal.check_lock_edges(packages, locked), [])

    def test_exact_pins_follow_the_members_own_lock_edges(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'Cargo.toml').write_text(
                '[workspace]\n[workspace.dependencies]\n'
                'digest = { package = "sha2", version = "=0.10.9" }\n'
                'serde_yaml = "=0.9.34"\n'
                '[package]\nname = "reader"\nversion = "0.1.0"\n'
                '[dependencies]\ndigest.workspace = true\nserde_yaml.workspace = true\n'
                '[build-dependencies]\nhelper = "=1.2"\n'
                '[dev-dependencies]\ncodec = "=2.0.0-rc.2"\n'
            )
            packages = ideal.workspace(metadata(root))
        reader = dict(name='reader', version='0.1.0', dependencies=['sha2 0.11.1', 'serde_yaml', 'helper', 'codec'])
        locked = [reader, dict(name='sha2', version='0.10.9', source='registry+index'),
                  dict(name='sha2', version='0.11.1', source='registry+index'),
                  dict(name='serde_yaml', version='0.9.34+deprecated', source='registry+index'),
                  dict(name='helper', version='1.2.3', source='registry+index'),
                  dict(name='codec', version='2.0.0-rc.1', source='registry+index')]
        self.assertEqual(ideal.check_lock_edges(packages, locked), [
            'Cargo.lock selects reader -> codec 2.0.0-rc.1, expected =2.0.0-rc.2',
            'Cargo.lock selects reader -> sha2 0.11.1, expected =0.10.9',
        ])
        reader['dependencies'][0] = 'sha2 0.10.9'
        locked[-1]['version'] = '2.0.0-rc.2'
        self.assertEqual(ideal.check_lock_edges(packages, locked), [])

    def test_lock_references_follow_the_source_when_a_git_package_moves(self):
        rev = '1' * 40
        datum = f'git+https://github.com/bijectionhq/datum.git?rev={rev}'
        keeper = f'git+https://github.com/bijectionhq/logkeeper.git?rev={rev}'
        primitive = dict(name='bijection-primitives', version='0.1.0', source=f'{datum}#{rev}')
        old = f'bijection-primitives 0.1.0 ({keeper})'
        law = dict(name='logkeeper-law', version='0.1.0', source=f'{keeper}#{rev}', dependencies=[old])
        self.assertEqual(ideal.check_lock_references([law, primitive, dict(primitive, source=law['source'])]), [])
        self.assertEqual(ideal.check_lock_references([law, primitive]), [
            f'Cargo.lock logkeeper-law -> {old} matches 0 packages',
        ])
        law['dependencies'] = ['bijection-primitives']
        self.assertEqual(ideal.check_lock_references([law, primitive]), [])

    def test_lock_references_distinguish_versions_of_the_same_library(self):
        client = dict(name='rtdb-client', version='0.1.0', dependencies=['sha2'])
        locked = [client, dict(name='sha2', version='0.10.9', source='registry+index'),
                  dict(name='sha2', version='0.11.1', source='registry+index')]
        self.assertEqual(ideal.check_lock_references(locked), [
            'Cargo.lock rtdb-client -> sha2 matches 2 packages',
        ])
        client['dependencies'] = ['sha2 0.10.9']
        self.assertEqual(ideal.check_lock_references(locked), [])

    def test_local_reference_has_no_source_suffix_when_versions_match(self):
        local = dict(name='rtdb-client', version='0.1.0', dependencies=['rtdb-client 0.1.0'])
        published = dict(name='rtdb-client', version='0.1.0', source='registry+index')
        self.assertEqual(ideal.check_lock_references([local, published]), [])

    def test_lock_pins_follow_the_package_and_its_transitive_siblings(self):
        repo = 'https://github.com/bijectionhq/datum.git'
        rev, old = '1' * 40, '2' * 40
        deps = {'geometry': dict(package='bijection-geometry', git=repo, rev=rev)}
        pinned = f'git+{repo}?rev={rev}#{rev}'
        direct = dict(name='bijection-geometry', source=pinned)
        sibling = dict(name='bijection-primitives', source=pinned)
        self.assertEqual(ideal.check_lock_pins(deps, [direct, sibling]), [])
        for package, stale in [(direct, 'registry+index'), (direct, f'git+{repo}?rev={old}#{old}'),
                               (sibling, f'git+{repo}?rev={rev}#{old}'), (sibling, f'git+{repo}#{old}')]:
            with self.subTest(package=package['name'], source=stale):
                self.assertEqual(ideal.check_lock_pins(deps, [dict(package, source=stale)]), [
                    f"Cargo.lock selects {stale} for {package['name']}, expected {pinned}",
                ])

    def test_workspace_pins_one_revision_per_repository(self):
        repo = 'https://github.com/bijectionhq/logkeeper.git'
        deps = {'logkeeper': dict(git=repo, rev='1' * 40), 'logkeeper-law': dict(git=repo, rev='2' * 40)}
        self.assertEqual(ideal.check_lock_pins(deps, []), [
            f'Cargo.toml pins logkeeper-law to a different revision of git+{repo}',
        ])

    def test_check_reports_stale_pins_before_locked_resolution(self):
        with patch.object(ideal, 'check_lock_pins', return_value=['stale revision']), \
                patch.object(ideal, 'declaration_problems', return_value=[]), \
                patch.object(ideal, 'resolved_metadata') as resolve, patch('builtins.print') as report:
            self.assertEqual(ideal.check_main(), 1)
            report.assert_called_once_with('crate-graph:', 'stale revision')
            resolve.assert_not_called()

    def test_check_reports_unlocked_and_unapproved_dependency_together(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'Cargo.toml').write_text(
                '[workspace]\nmembers = ["plan"]\n[workspace.dependencies]\n'
            )
            (root / 'plan').mkdir()
            (root / 'plan/Cargo.toml').write_text(
                '[package]\nname = "rtdb-plan"\nversion = "0.1.0"\n[dependencies]\nleft-pad = "1"\n'
            )
            (root / 'Cargo.lock').write_text('[[package]]\nname = "rtdb-plan"\nversion = "0.1.0"\n')
            policy = root / 'third_party.json'
            policy.write_text('{}')
            with patch.object(ideal, 'REPO', root), patch.object(third_party, 'POLICY', policy), \
                    patch.object(ideal, 'resolved_metadata') as resolve, patch('builtins.print') as report:
                self.assertEqual(ideal.check_main(), 1)
                self.assertEqual(report.call_args_list, [
                    call('crate-graph:', 'Cargo.lock lacks rtdb-plan -> left-pad'),
                    call('crate-graph:', 'rtdb-plan uses left-pad, which has no premise in third_party.json'),
                ])
                resolve.assert_not_called()

    def test_document_matches_membership_and_reason(self):
        allowed = {('normal', 'rtdb-query', 'rtdb-sql'): ('cut-query', 'Move binding.')}
        doc = [f'## {number}. {band}\n**Crates.** ' + ', '.join(f'`rtdb-{name}`' for name in crates.split()) + '.'
               for number, (band, crates) in enumerate(ideal.BANDS.items(), 1)]
        doc += [QUARANTINE]
        doc.append('## Forbidden edges')
        forbidden = [f'| `{src}` | `{dst}` | {reason} |' for (src, dst), reason in sorted(ideal.FORBIDDEN.items())]
        doc.extend(forbidden)
        doc.extend(['## Known violations', '| normal | `rtdb-query` | `rtdb-sql` | `cut-query` | Move binding. |'])
        self.assertEqual(ideal.check_doc('\n'.join(doc), allowed), [])
        doc[0], doc[1] = doc[1], doc[0]
        doc[-1] = doc[-1].replace('Move binding.', 'Move execution.')
        self.assertEqual(ideal.check_doc('\n'.join(doc), allowed), [
            'layer order differs between README.md and ideal.py',
            'normal rtdb-query -> rtdb-sql differs between README.md and inversions.allow',
        ])

    def test_document_lists_every_forbidden_edge_with_its_reason(self):
        doc = [f'## {number}. {band}\n**Crates.** ' + ', '.join(f'`rtdb-{name}`' for name in crates.split()) + '.'
               for number, (band, crates) in enumerate(ideal.BANDS.items(), 1)]
        doc += [QUARANTINE]
        doc.append('## Forbidden edges')
        rows = {pair: f'| `{pair[0]}` | `{pair[1]}` | {reason} |' for pair, reason in ideal.FORBIDDEN.items()}
        self.assertEqual(ideal.check_doc('\n'.join(doc + list(rows.values())), {}), [])
        for (src, dst), row in rows.items():
            missing = [other for other in rows.values() if other != row]
            self.assertEqual(ideal.check_doc('\n'.join(doc + missing), {}), [
                f'forbidden {src} -> {dst} differs between README.md and ideal.py',
            ])
            reworded = missing + [row.replace(ideal.FORBIDDEN[(src, dst)], 'Some other reason.')]
            self.assertEqual(ideal.check_doc('\n'.join(doc + reworded), {}), [
                f'forbidden {src} -> {dst} differs between README.md and ideal.py',
            ])

    def test_each_forbidden_edge_fires_under_every_dependency_kind(self):
        self.assertEqual(set(ideal.FORBIDDEN), {
            ('rtdb-engine', 'rtdb-fold-persisted'),
            ('rtdb-engine-memory', 'rtdb-fold-persisted'),
            ('rtdb-adapter-services', 'rtdb-fold-persisted'),
            *{(f'rtdb-{src}', 'rtdb-fold-contract') for src in (
                'cell-custody', 'cell-records', 'flight-sql', 'fold-core', 'gc', 'native-api', 'pgwire', 'session',
            )},
            *{('rtdb-fold-contract', f'rtdb-{dst}') for dst in (
                'arrow-ipc', 'blob', 'catalog', 'columnar', 'cow-tree', 'erase-ledger', 'fold-persisted', 'format',
                'index', 'ipc', 'keys', 'log', 'read', 'reclaim', 'reclaim-ledger', 'scratch', 'store', 'tx-contract',
                'typed-index', 'unit-store',
            )},
            *{('rtdb-fold-contract', dst) for dst in (
                'arrow', 'arrow-arith', 'arrow-array', 'arrow-bit-utils', 'arrow-buffer', 'arrow-cast', 'arrow-cmp',
                'arrow-data', 'arrow-flight', 'arrow-ipc', 'arrow-ord', 'arrow-row', 'arrow-schema', 'arrow-select',
                'arrow-string', 'parquet',
            )},
            ('rtdb-adapter-server', 'rtdb-grpc'),
            ('rtdb-cell-custody', 'rtdb-catalog'),
            ('rtdb-cell-custody', 'rtdb-erase-ledger'),
            ('rtdb-cell-custody', 'rtdb-erasure'),
            ('rtdb-cell-custody', 'rtdb-fold-persisted'),
            ('rtdb-cell-custody', 'rtdb-store'),
            ('rtdb-cell-custody', 'rtdb-unit-store'),
            ('rtdb-cell-ingress', 'rtdb-identity'),
            ('rtdb-cell-records', 'rtdb-bounds'),
            ('rtdb-cell-records', 'rtdb-changes'),
            ('rtdb-cell-records', 'rtdb-series'),
            ('rtdb-cell-records', 'rtdb-submit'),
            ('rtdb-cell-records', 'rtdb-typed-plan'),
            ('rtdb-deploy', 'rtdb-adapter-services'),
            ('rtdb-deploy', 'rtdb-host'),
            ('rtdb-dr-export', 'rtdb-tx'),
            ('rtdb-dr-recovery', 'rtdb-history'),
            ('rtdb-effects', 'rtdb-domain'),
            ('rtdb-erasure', 'rtdb-schema'),
            ('rtdb-fold-core', 'rtdb-history'),
            ('rtdb-format', 'rtdb-history'),
            ('rtdb-gc', 'rtdb-fold-persisted'),
            ('rtdb-guidance', 'rtdb-effects'),
            ('rtdb-iam', 'rtdb-dr-recovery'),
            ('rtdb-iam', 'rtdb-keys'),
            ('rtdb-lineage', 'rtdb-value'),
            ('rtdb-maintenance', 'rtdb-tx'),
            ('rtdb-plan', 'rtdb-read'),
            ('rtdb-plan', 'rtdb-schema'),
            ('rtdb-plan', 'rtdb-submit'),
            ('rtdb-read-token', 'rtdb-index'),
            ('rtdb-resolve', 'rtdb-database'),
            ('rtdb-s3', 'rtdb-identity-records'),
            ('rtdb-cell-records', 'rtdb-history'),
            ('rtdb-cell-records', 'rtdb-store'),
            ('rtdb-served', 'rtdb-effects'),
            ('rtdb-token-issuer', 'rtdb-store'),
            ('rtdb-token-issuer', 'rtdb-unit-store'),
            ('rtdb-trust', 'rtdb-effects'),
            ('rtdb-typed-index', 'rtdb-read'),
            ('rtdb-dr-export', 'rtdb-unit-store'),
            *{(f'rtdb-{src}', 'rtdb-blob') for src in (
                'catalog', 'dr-export', 'file-rewrite', 'query-scan', 'token-issuer', 'writer-index',
            )},
            *{(f'rtdb-{src}', 'rtdb-unit-contract') for src in (
                'cell-custody', 'cell-records', 'fold-contract', 'native-api', 'pgwire',
            )},
            *{('rtdb-unit-contract', f'rtdb-{dst}') for dst in (
                'arrow-ipc', 'blob', 'budget', 'columnar', 'effects', 'fold-persisted', 'format', 'index', 'index-section',
                'ipc', 'keys', 'log', 'observe', 'read-tiers', 'reclaim', 'scratch', 'store', 'unit-store',
            )},
            *{('rtdb-unit-contract', dst) for dst in (
                'arrow', 'arrow-array', 'arrow-buffer', 'arrow-ipc', 'arrow-schema', 'memmap2', 'parquet', 'rustix', 'tokio', 'tokio-util',
            )},
            ('rtdb-unit-store', 'rtdb-index'),
            ('rtdb-writer-index', 'rtdb-tx'),
            ('rtdb-writer-retention', 'rtdb-tx'),
            ('rtdb-adapter-feeds', 'rtdb-plan'),
            ('rtdb-adapter-feeds', 'rtdb-erase-ledger'),
            ('rtdb-host-config', 'rtdb-erase-ledger'),
            ('rtdb-client-api', 'rtdb-budget'),
            ('rtdb-client-api', 'rtdb-plan'),
            ('rtdb-client-api', 'rtdb-query'),
            ('rtdb-cell-custody', 'rtdb-cell'),
            ('rtdb-cell-custody', 'rtdb-cell-ingress'),
            ('rtdb-cell-ingress', 'rtdb-cell'),
            ('rtdb-dr-export', 'rtdb-writer'),
            ('rtdb-pool-feed', 'rtdb-cell'),
            ('rtdb-writer-index', 'rtdb-writer'),
            ('rtdb-writer-retention', 'rtdb-writer'),
            ('rtdb-operator-client', 'rtdb-adapter-api'),
            ('rtdb-operator-client', 'rtdb-cell'),
            ('rtdb-adapter-api', 'rtdb-cell'),
            ('rtdb-adapter-api', 'rtdb-cell-membership'),
            ('rtdb-adapter-api', 'rtdb-cell-records'),
            ('rtdb-adapter-api', 'rtdb-database'),
            ('rtdb-adapter-api', 'rtdb-session'),
            ('rtdb-adapter-server', 'rtdb-session'),
            ('rtdb-adapter-server', 'rtdb-tx'),
            ('rtdb-adapter-services', 'rtdb-session'),
            ('rtdb-adapter-services', 'rtdb-tx'),
            ('rtdb-cell-records', 'rtdb-database'),
            ('rtdb-cell-records', 'rtdb-erasure'),
            ('rtdb-cell-records', 'rtdb-fold-persisted'),
            ('rtdb-cell-records', 'rtdb-lineage'),
            ('rtdb-cell-records', 'rtdb-reclaim-ledger'),
            ('rtdb-cell-records', 'rtdb-tx'),
            ('rtdb-cell-records', 'rtdb-query'),
            ('rtdb-cell-records', 'rtdb-read'),
            ('rtdb-cell-records', 'rtdb-unit-store'),
            ('rtdb-cell-records', 'rtdb-writer'),
            ('rtdb-cell-records', 'tokio'),
            ('rtdb-query', 'rustls'),
            ('rtdb-query', 'logkeeper-net'),
            ('rtdb-ffi', 'rustls'),
            ('rtdb-ffi', 'parquet'),
            ('rtdb-ffi', 'logkeeper-net'),
            ('rtdb-ffi', 'keyhome'),
            ('rtdb-ffi', 'logkeeper-keeper'),
            ('rtdb-ffi-sql', 'rtdb-engine-memory'),
            ('rtdb-ffi-sql', 'rtdb-session'),
            ('rtdb-ffi-sql', 'keyhome'),
            ('rtdb-ffi-sql', 'logkeeper-keeper'),
            ('rtdb-ffi-sql', 'parquet'),
            ('rtdb-cell-records', 'rustls'),
            ('rtdb-embedded', 'hyper'),
            ('rtdb-embedded', 'rtdb-client'),
            ('rtdb-embedded', 'tonic'),
            ('rtdb-ffi', 'hyper'),
            ('rtdb-ffi-ephemeral', 'hyper'),
            ('rtdb-ffi-sql', 'hyper'),
            ('rtdb-ffi', 'rtdb-auth'),
            ('rtdb-ffi-ephemeral', 'rtdb-auth'),
            ('rtdb-ffi-sql', 'rtdb-auth'),
            ('rtdb-ffi', 'rtdb-cell'),
            ('rtdb-ffi-ephemeral', 'rtdb-cell'),
            ('rtdb-ffi-sql', 'rtdb-cell'),
            ('rtdb-ffi', 'rtdb-client'),
            ('rtdb-ffi-ephemeral', 'rtdb-client'),
            ('rtdb-ffi-sql', 'rtdb-client'),
            ('rtdb-ffi', 'rtdb-flight-sql'),
            ('rtdb-ffi-ephemeral', 'rtdb-flight-sql'),
            ('rtdb-ffi-sql', 'rtdb-flight-sql'),
            ('rtdb-ffi', 'rtdb-grpc'),
            ('rtdb-ffi-ephemeral', 'rtdb-grpc'),
            ('rtdb-ffi-sql', 'rtdb-grpc'),
            ('rtdb-ffi', 'rtdb-host'),
            ('rtdb-ffi-ephemeral', 'rtdb-host'),
            ('rtdb-ffi-sql', 'rtdb-host'),
            ('rtdb-ffi', 'rtdb-outbound'),
            ('rtdb-ffi-ephemeral', 'rtdb-outbound'),
            ('rtdb-ffi-sql', 'rtdb-outbound'),
            ('rtdb-ffi', 'rtdb-pgwire'),
            ('rtdb-ffi-ephemeral', 'rtdb-pgwire'),
            ('rtdb-ffi-sql', 'rtdb-pgwire'),
            ('rtdb-ffi', 'tonic'),
            ('rtdb-ffi-ephemeral', 'tonic'),
            ('rtdb-ffi-sql', 'tonic'),
            ('rtdb-flight-sql', 'rtdb-catalog'),
            ('rtdb-flight-sql', 'rtdb-cow-tree'),
            ('rtdb-flight-sql', 'rtdb-erase-ledger'),
            ('rtdb-flight-sql', 'rtdb-file-rewrite'),
            ('rtdb-flight-sql', 'rtdb-fold-persisted'),
            ('rtdb-flight-sql', 'rtdb-store'),
            ('rtdb-native-api', 'rtdb-catalog'),
            ('rtdb-native-api', 'rtdb-blob'),
            ('rtdb-native-api', 'rtdb-cow-tree'),
            ('rtdb-native-api', 'rtdb-erase-ledger'),
            ('rtdb-native-api', 'rtdb-fold-core'),
            ('rtdb-native-api', 'rtdb-file-rewrite'),
            ('rtdb-native-api', 'rtdb-fold-persisted'),
            ('rtdb-native-api', 'rtdb-keys'),
            ('rtdb-native-api', 'rtdb-lineage'),
            ('rtdb-native-api', 'rtdb-log'),
            ('rtdb-native-api', 'rtdb-maintenance'),
            ('rtdb-native-api', 'rtdb-plan'),
            ('rtdb-native-api', 'rtdb-query'),
            ('rtdb-native-api', 'rtdb-resolve'),
            ('rtdb-native-api', 'rtdb-sql'),
            ('rtdb-native-api', 'rtdb-store'),
            ('rtdb-native-api', 'rtdb-tx'),
            ('rtdb-native-api', 'rtdb-unit-store'),
            ('rtdb-native-api', 'rtdb-writer'),
            ('rtdb-pgwire', 'rtdb-blob'),
            ('rtdb-pgwire', 'rtdb-catalog'),
            ('rtdb-pgwire', 'rtdb-erase-ledger'),
            ('rtdb-pgwire', 'rtdb-fold-core'),
            ('rtdb-pgwire', 'rtdb-file-rewrite'),
            ('rtdb-pgwire', 'rtdb-fold-persisted'),
            ('rtdb-pgwire', 'rtdb-keys'),
            ('rtdb-pgwire', 'rtdb-lineage'),
            ('rtdb-pgwire', 'rtdb-log'),
            ('rtdb-pgwire', 'rtdb-maintenance'),
            ('rtdb-pgwire', 'rtdb-plan'),
            ('rtdb-pgwire', 'rtdb-query'),
            ('rtdb-pgwire', 'rtdb-resolve'),
            ('rtdb-pgwire', 'rtdb-sql'),
            ('rtdb-pgwire', 'rtdb-tx'),
            ('rtdb-pgwire', 'rtdb-unit-store'),
            ('rtdb-pgwire', 'rtdb-writer'),
            ('rtdb-session', 'rtdb-auth'),
            ('rtdb-session', 'rtdb-catalog'),
            ('rtdb-session', 'rtdb-cell'),
            ('rtdb-session', 'rtdb-cell-membership'),
            ('rtdb-session', 'rtdb-cell-records'),
            ('rtdb-session', 'rtdb-cow-tree'),
            ('rtdb-session', 'rtdb-erase-ledger'),
            ('rtdb-session', 'rtdb-fold-core'),
            ('rtdb-session', 'rtdb-file-rewrite'),
            ('rtdb-session', 'rtdb-fold-persisted'),
            ('rtdb-session', 'rtdb-store'),
            ('rtdb-session', 'rtdb-tx'),
            ('rtdb-session', 'rtdb-writer'),
            ('rtdb-sql-indexes', 'rtdb-store'),
            ('rtdb-sql-indexes', 'tokio'),
        })
        for src, dst in ideal.FORBIDDEN:
            for kind in (None, 'build', 'dev'):
                packages = {name: {'dependencies': []} for name in ideal.MAP}
                packages[src] = {'dependencies': [dict(name=dst, kind=kind, optional=False, target=None)]}
                found = ideal.inversions(packages) | ideal.forbidden_edges(packages)
                edge = (kind or 'normal', src, dst)
                if edge == ('dev', 'rtdb-writer-index', 'rtdb-tx'):
                    self.assertEqual(ideal.forbidden_edges(packages), set())
                    continue
                self.assertEqual(ideal.forbidden_edges(packages), {edge})
                reason = ideal.FORBIDDEN[(src, dst)]
                self.assertEqual(ideal.check(packages, found, {}), [
                    f'forbidden {kind or "normal"} {src} -> {dst}: {reason}',
                ])
        self.assertTrue(ideal.permits('rtdb-sql-indexes', 'rtdb-store', 'normal'),
                        'the plug-in rule alone admits the store port; the forbidden edge is what refuses it')
        self.assertTrue(ideal.permits('rtdb-native-api', 'rtdb-store', 'dev'),
                        'the layer rules alone admit a protocol test on the store; the forbidden edge is what refuses it')
        self.assertTrue(ideal.permits('rtdb-native-api', 'rtdb-fold-persisted', 'dev'),
                        'the layer rules alone admit a protocol test on fold reads; the forbidden edge is what refuses it')
        self.assertTrue(ideal.permits('rtdb-flight-sql', 'rtdb-store', 'dev'),
                        'the layer rules alone admit a Flight test on the store; the forbidden edge is what refuses it')
        self.assertTrue(ideal.permits('rtdb-session', 'rtdb-writer', 'dev'),
                        'the layer rules alone admit a session test on the writer; the forbidden edge is what refuses it')

    def test_index_storage_can_reach_blob_but_not_transaction_admission_or_the_writer(self):
        index = 'rtdb-writer-index'
        store = 'rtdb-unit-store'
        packages = {
            index: dict(dependencies=[dict(name=store, kind=None, optional=True), dict(name='rtdb-tx', kind='dev')],
                        features={'storage': [f'dep:{store}']}),
            store: dict(dependencies=[dict(name='rtdb-blob', kind=None)]),
        }
        self.assertEqual(ideal.forbidden_edges(packages), set())
        packages[store]['dependencies'].extend(dict(name=name, kind=None) for name in ('rtdb-tx', 'rtdb-writer'))
        self.assertEqual(ideal.forbidden_edges(packages), {
            ('normal', index, 'rtdb-tx'),
            ('normal', index, 'rtdb-writer'),
        })

    def test_client_contract_cannot_enable_operator_memory_through_an_optional_feature(self):
        packages = {
            'rtdb-client-api': dict(dependencies=[dict(name='rtdb-read', kind=None)],
                                   features={'arrow': ['rtdb-read/execution']}),
            'rtdb-read': dict(dependencies=[dict(name='rtdb-budget', kind=None, optional=True)],
                                    features={'execution': ['dep:rtdb-budget']}),
        }
        self.assertEqual(ideal.forbidden_edges(packages), {('normal', 'rtdb-client-api', 'rtdb-budget')})
        packages['rtdb-client-api']['features']['arrow'] = []
        self.assertEqual(ideal.forbidden_edges(packages), set())

    def test_an_allowlist_entry_cannot_exempt_a_forbidden_edge(self):
        packages = {name: {'dependencies': []} for name in ideal.MAP}
        packages['rtdb-sql-indexes'] = {'dependencies': [dict(name='rtdb-store', kind=None)]}
        found = ideal.inversions(packages) | ideal.forbidden_edges(packages)
        allowed = {('normal', 'rtdb-sql-indexes', 'rtdb-store'): ('cut-index', 'Keep the store.')}
        self.assertEqual(ideal.check(packages, found, allowed), [
            'normal rtdb-sql-indexes -> rtdb-store is forbidden outright: remove it from inversions.allow',
        ])

    def test_unrelated_external_and_permitted_edges_are_not_forbidden(self):
        packages = {name: {'dependencies': []} for name in ideal.MAP}
        packages['rtdb-sql-indexes'] = {'dependencies': [dict(name='bytes', kind=None),
                                                           dict(name='rtdb-fold-persisted', kind=None)]}
        packages['rtdb-query'] = {'dependencies': [dict(name='rtdb-store', kind=None), dict(name='tokio', kind=None)]}
        self.assertEqual(ideal.forbidden_edges(packages), set())

    def test_keeper_fixtures_use_the_log_port_even_for_loss_evidence(self):
        for crate in (*ideal.BANDS['Write path'].split(), 'cell', 'host'):
            src = f'rtdb-{crate}'
            for dst in ('logkeeper', 'logkeeper-contract', 'logkeeper-proto', 'logkeeper-testkit'):
                for kind in ('normal', 'dev', 'build'):
                    with self.subTest(src=src, dst=dst, kind=kind):
                        self.assertTrue(ideal.quarantined(src, dst, kind))

    def test_frame_evidence_reads_the_contract_without_the_protocol(self):
        for dst in ('logkeeper-contract', 'logkeeper-law'):
            self.assertFalse(ideal.quarantined('rtdb-frame-evidence', dst, 'normal'))
        for kind in ('normal', 'dev', 'build'):
            self.assertTrue(ideal.quarantined('rtdb-frame-evidence', 'logkeeper-proto', kind))

    def test_engine_edges_are_limited_to_designated_ports_and_existing_band_one_edges(self):
        workspace = ideal.workspace(metadata(ideal.REPO))
        self.assertEqual(ideal.stale_logkeeper_edges(workspace), [])
        declared = {(dep['kind'], src, dep['name']) for src, package in workspace.items()
                    for dep in package['dependencies']}
        with patch.dict(ideal.LOGKEEPER_BAND_ONE, {('dev', 'rtdb-query'): {'logkeeper-future'}}):
            self.assertEqual(ideal.stale_logkeeper_edges(workspace), [
                'dev rtdb-query -> logkeeper-future no longer needs a Band 1 entry: remove it from LOGKEEPER_BAND_ONE',
            ])
        for dst in ('logkeeper', 'logkeeper-local', 'logkeeper-testkit', 'logkeeper-contract', 'logkeeper-durable',
                    'logkeeper-net', 'logkeeper-keeper', 'logkeeper-proto', 'logkeeper-law', 'logkeeper-pki',
                    'logkeeper-primitives', 'logkeeper-segment-keys', 'logkeeper-objects', 'logkeeper-objects-fs',
                    'logkeeper-wire-sim', 'logkeeper-future', 'bijection-primitives'):
            for kind in (None, 'build', 'dev'):
                with self.subTest(dst=dst, kind=kind):
                    packages = {src: dict(dependencies=[dict(name=dst, rename='renamed', kind=kind)])
                                for src in ideal.MAP.keys() | {'rtdb-future'}}
                    permitted = {
                        'logkeeper': {'rtdb-log', 'rtdb-local-log'},
                        'logkeeper-local': {'rtdb-local-log'},
                        'logkeeper-contract': {'rtdb-log'},
                        'logkeeper-testkit': {'rtdb-log', 'rtdb-testkit', 'rtdb-sim'},
                    }.get(dst, set()) if kind != 'build' else set()
                    if kind != 'build':
                        permitted |= {src for src in packages if (kind, src, dst) in declared
                                      and (kind == 'dev' or src not in ideal.LOG_CONTRACT_QUARANTINE)}
                    expected = {(kind or 'normal', src, dst) for src in packages.keys() - permitted}
                    self.assertEqual(ideal.quarantined_edges(packages), expected)
                    self.assertEqual(ideal.inversions(packages), expected)
                    for edge in expected:
                        self.assertEqual(ideal.outright_reason(edge), ideal.FORBIDDEN.get(edge[1:], ideal.QUARANTINE_REASON))

    def test_upstream_packages_require_an_explicit_port_even_without_the_engine_prefix(self):
        for repo in ('logkeeper', 'datum'):
            for kind in (None, 'build', 'dev'):
                dep = dict(name='new-internal', rename='bytes', kind=kind,
                           source=f'git+https://github.com/bijectionhq/{repo}.git?rev=0')
                packages = {'rtdb-log': dict(dependencies=[dep])}
                expected = {(kind or 'normal', 'rtdb-log', 'new-internal')}
                self.assertEqual(ideal.quarantined_edges(packages), expected)
                self.assertEqual(ideal.inversions(packages), expected)
                self.assertTrue(any('forbidden outright' in problem for problem in
                                    ideal.check(packages, expected, {next(iter(expected)): ('lane', 'reason')})))

    def test_shared_libraries_do_not_inherit_the_engine_quarantine_from_the_git_url(self):
        packages = {src: dict(dependencies=[
            dict(name=dst, kind=None, source=f'git+https://github.com/bijectionhq/{repo}.git?rev=0')
            for repo in ('logkeeper', 'datum')
            for dst in ('bijection-effects', 'bijection-geometry', 'bijection-outbound', 'bijection-object-store', 'bijection-sim-wire',
                        'dst-engine', 'fault-sites')
        ]) for src in ('rtdb-domain', 'rtdb-net', 'rtdb-testkit')}
        self.assertEqual(ideal.quarantined_edges(packages) | ideal.inversions(packages), set())
        for src, package in packages.items():
            for dep in package['dependencies']:
                self.assertTrue(ideal.permits(src, dep['name'], 'normal'))

    def test_only_keys_can_take_the_custody_dependency(self):
        for kind in ('normal', 'dev', 'build'):
            for src in ideal.MAP:
                allowed = src == 'rtdb-keys' and kind == 'normal'
                packages = {src: dict(dependencies=[dict(name='keyhome', rename='renamed', kind=kind)])}
                self.assertEqual(ideal.permits(src, 'keyhome', kind), allowed)
                self.assertEqual(ideal.quarantined_edges(packages), set() if allowed else {(kind, src, 'keyhome')})
                self.assertEqual(ideal.outright_reason((kind, src, 'keyhome')) is None, allowed)

    def test_key_custody_stays_out_of_query(self):
        packages = {'rtdb-query': dict(dependencies=[dict(name='keyhome', kind=None)])}
        self.assertEqual(ideal.quarantined_edges(packages), {('normal', 'rtdb-query', 'keyhome')})

    def test_the_document_names_every_quarantined_crate(self):
        text = ideal.TARGET.read_text()
        before, marker, quarantine = text.partition('**Quarantined crates.**')
        mutated = before + marker + quarantine.replace('`rtdb-tx`, ', '', 1)
        self.assertNotEqual(mutated, text)
        self.assertEqual(ideal.check_doc(mutated, {}), [
            'the Logkeeper quarantine of rtdb-tx differs between README.md and ideal.py',
        ])

    def test_external_bans_cross_workspace_crates_before_entering_registry_dependencies(self):
        packages = {
            'rtdb-cell-records': {'id': 'records', 'dependencies': [dict(name='rtdb-net', kind=None)]},
            'rtdb-net': {'id': 'net', 'dependencies': [dict(name='transport', kind=None)]},
        }
        meta = {'workspace_members': ['records', 'net'], 'packages': [
            *packages.values(), {'id': 'dep', 'name': 'transport'}, {'id': 'tls', 'name': 'rustls'},
        ], 'resolve': {'nodes': [
            {'id': 'net', 'deps': [{'pkg': 'dep', 'dep_kinds': [{'kind': None}]}]},
            {'id': 'dep', 'deps': [{'pkg': 'tls'}]},
        ]}}
        edge = {('normal', 'rtdb-cell-records', 'rustls')}
        self.assertEqual(ideal.forbidden_edges(packages, meta), edge)
        packages['rtdb-net']['dependencies'] = [dict(name='rustls', kind=None)]
        self.assertEqual(ideal.forbidden_edges(packages), edge)
        packages['rtdb-net']['dependencies'][0]['kind'] = 'dev'
        self.assertEqual(ideal.forbidden_edges(packages), set())

    def test_only_the_local_journal_brings_the_directory_keeper_and_key_home(self):
        for src in ('rtdb-ffi', 'rtdb-ffi-sql'):
            deps = {
                src: ['rtdb-local-log'],
                'rtdb-local-log': ['logkeeper-local'],
                'logkeeper-local': ['logkeeper-keeper', 'keyhome', 'logkeeper-segment-keys'],
                'logkeeper-segment-keys': ['keyhome'],
                'logkeeper-keeper': [], 'keyhome': [],
            }
            workspace, meta = resolved_graph(deps)
            self.assertEqual(ideal.forbidden_edges(workspace, meta), set())
            by_name = {pkg['name']: pkg for pkg in meta['packages']}
            home = by_name['keyhome']
            home['source'] = by_name['logkeeper-local']['source']
            self.assertEqual(ideal.forbidden_edges(workspace, meta), {('normal', src, 'keyhome')})
            home['source'] = 'git+https://github.com/bijectionhq/datum.git?rev=0#0'
            self.assertEqual(ideal.forbidden_edges(workspace, meta), {('normal', src, 'keyhome')})
            deps[src].append('logkeeper-local')
            self.assertEqual(ideal.forbidden_edges(*resolved_graph(deps)), {
                ('normal', src, 'logkeeper-keeper'), ('normal', src, 'keyhome'),
            })
            deps[src].pop()
            deps['rtdb-local-log'].append('logkeeper-segment-keys')
            self.assertEqual(ideal.forbidden_edges(*resolved_graph(deps)), {('normal', src, 'keyhome')})
            deps['rtdb-local-log'].pop()
            deps['logkeeper-local'][0] = dict(name='logkeeper-keeper', kind='build')
            self.assertEqual(ideal.forbidden_edges(*resolved_graph(deps)), {('normal', src, 'logkeeper-keeper')})

    def test_a_runtime_feature_of_another_consumer_does_not_link_the_plugin(self):
        src = 'rtdb-sql-indexes'
        port = dict(name='effects', rename='clock', kind=None, features=[])
        packages = {
            src: dict(id='plugin', dependencies=[dict(name='rtdb-lang', kind=None)]),
            'rtdb-lang': dict(id='lang', dependencies=[port]),
            'rtdb-host': dict(id='host', dependencies=[dict(port, features=['host'])]),
        }
        runtime = dict(name='tokio', kind=None, optional=True)
        effects = dict(id='port', name='effects', features={'host': ['dep:tokio']}, dependencies=[runtime])
        meta = {'workspace_members': ['plugin', 'lang', 'host'], 'packages': [
            *packages.values(), effects, dict(id='runtime', name='tokio'),
        ], 'resolve': {'nodes': [
            dict(id='lang', deps=[dict(pkg='port')]),
            dict(id='host', deps=[dict(pkg='port')]),
            dict(id='port', deps=[dict(pkg='runtime')]),
        ]}}
        self.assertEqual(ideal.forbidden_edges(packages, meta), set())
        edge = {('normal', src, 'tokio')}
        packages['rtdb-lang']['features'] = {'default': ['clock/host']}
        self.assertEqual(ideal.forbidden_edges(packages, meta), edge)
        packages['rtdb-lang']['features'] = {}
        effects['features']['default'] = ['host']
        self.assertEqual(ideal.forbidden_edges(packages, meta), edge)
        port['uses_default_features'] = False
        self.assertEqual(ideal.forbidden_edges(packages, meta), set())
        runtime['optional'] = False
        self.assertEqual(ideal.forbidden_edges(packages, meta), edge)

    def test_an_external_crates_own_tests_do_not_enable_its_transport_for_readers(self):
        src = 'rtdb-query'
        client = dict(name='logkeeper', kind=None, features=[])
        transport = dict(name='logkeeper-net', kind=None, optional=True)
        packages = {src: dict(id='reader', dependencies=[client])}
        meta = {'workspace_members': ['reader'], 'packages': [
            dict(id='client', name='logkeeper', features={'stream': ['dep:logkeeper-net']},
                 dependencies=[transport, dict(transport, kind='dev', optional=False, features=['sim'])]),
            dict(id='net', name='logkeeper-net'),
        ], 'resolve': {'nodes': [
            dict(id='reader', deps=[dict(pkg='client')]),
            dict(id='client', deps=[dict(pkg='net', dep_kinds=[dict(kind=None)])]),
        ]}}
        self.assertEqual(ideal.forbidden_edges(packages, meta), set())
        client['features'] = ['stream']
        self.assertEqual(ideal.forbidden_edges(packages, meta), {('normal', src, 'logkeeper-net')})

    def test_optional_external_transport_is_checked_per_dependency_kind(self):
        src = 'rtdb-embedded'
        store = dict(name='store', kind=None, features=[])
        helper = dict(store, kind='dev')
        packages = {src: dict(id='embedded', dependencies=[store, helper])}
        meta = {'workspace_members': ['embedded'], 'packages': [
            dict(id='store', name='store', features={'cloud': ['dep:hyper']},
                 dependencies=[dict(name='hyper', kind=None, optional=True)]),
            dict(id='http', name='hyper'),
        ], 'resolve': {'nodes': [
            dict(id='embedded', deps=[dict(pkg='store')]),
            dict(id='store', deps=[dict(pkg='http')]),
        ]}}
        for kind in ('dev', 'build'):
            helper.update(kind=kind, features=[])
            self.assertEqual(ideal.forbidden_edges(packages, meta), set())
            helper['features'] = ['cloud']
            self.assertEqual(ideal.forbidden_edges(packages, meta), {(kind, src, 'hyper')})

    def test_transitive_external_forbidden_edge_is_caught(self):
        packages = {name: {'id': f'ws:{name}', 'dependencies': []} for name in ideal.MAP}
        packages['rtdb-sql-indexes'] = {
            'id': 'ws:rtdb-sql-indexes',
            'dependencies': [dict(name='tokio-util', kind=None)],
        }
        meta = {
            'workspace_members': [pkg['id'] for pkg in packages.values()],
            'packages': list(packages.values()) + [
                {'id': 'ext:tokio-util', 'name': 'tokio-util', 'dependencies': []},
                {'id': 'ext:tokio', 'name': 'tokio', 'dependencies': []},
            ],
            'resolve': {
                'nodes': [
                    {
                        'id': 'ws:rtdb-sql-indexes',
                        'deps': [{'pkg': 'ext:tokio-util', 'dep_kinds': [{'kind': None}]}],
                    },
                    {
                        'id': 'ext:tokio-util',
                        'deps': [{'pkg': 'ext:tokio', 'dep_kinds': [{'kind': None}]}],
                    },
                    {'id': 'ext:tokio', 'deps': []},
                ],
            },
        }
        self.assertEqual(
            ideal.forbidden_edges(packages, meta),
            {('normal', 'rtdb-sql-indexes', 'tokio')},
        )

    def test_an_embedded_artifact_answers_for_everything_that_it_links(self):
        def manifest(name, *dependencies, features=()):
            return {'id': f'ws:{name}', 'name': name, 'features': dict(features), 'dependencies': [
                dict(name=dst, kind=kind, optional=optional, features=list(enabled))
                for dst, kind, optional, enabled in dependencies]}

        def found(enabled, resolve=None):
            packages = {name: manifest(name) for name in ideal.MAP}
            packages['rtdb-ffi'] = manifest('rtdb-ffi', ('rtdb-engine', None, False, enabled))
            packages['rtdb-engine'] = manifest(
                'rtdb-engine', ('rtdb-host', None, True, ()), ('rtdb-cell', 'dev', False, ()),
                ('tonic', None, True, ()), ('relay', None, False, ()),
                features={'served': ['dep:rtdb-host'], 'wired': ['dep:tonic']})
            meta = {'workspace_members': [pkg['id'] for pkg in packages.values()],
                    'packages': [*packages.values(), {'id': 'ext:relay', 'name': 'relay'}, {'id': 'ext:hyper', 'name': 'hyper'}],
                    'resolve': resolve}
            return ideal.forbidden_edges(packages, meta)

        self.assertEqual(found(()), set())
        self.assertEqual(found(('served',)), {('normal', 'rtdb-ffi', 'rtdb-host')})
        self.assertEqual(found(('wired',)), {('normal', 'rtdb-ffi', 'tonic')})
        self.assertEqual(found((), {'nodes': [
            {'id': 'ws:rtdb-engine', 'deps': [{'pkg': 'ext:relay', 'dep_kinds': [{'kind': None}]}]},
            {'id': 'ext:relay', 'deps': [{'pkg': 'ext:hyper', 'dep_kinds': [{'kind': None}]}]},
        ]}), {('normal', 'rtdb-ffi', 'hyper')})

    def test_a_build_script_reads_no_file_of_another_crate(self):
        with tempfile.TemporaryDirectory() as temp:
            repo = Path(temp).resolve()
            packages = {}
            for name in ('alpha', 'beta'):
                crate = repo / 'crates' / name
                crate.mkdir(parents=True)
                (crate / 'build.rs').write_text('fn main() {}\n')
                packages[name] = {'manifest_path': str(crate / 'Cargo.toml'),
                                  'targets': [{'kind': ['custom-build'], 'src_path': str(crate / 'build.rs')}]}
            script = repo / 'crates/alpha/build.rs'
            self.assertEqual(ideal.build_script_escapes(packages, repo), set())
            script.write_text('// ../beta/proto\nfn main() { println!("cargo:rerun-if-changed=../beta/proto"); read("../../proto/a.proto"); }\n')
            self.assertEqual(ideal.build_script_escapes(packages, repo), {('path', 'crates/alpha/build.rs', 'crates/beta/proto')})

    def test_literal_path_cannot_mount_another_package_in_any_configuration(self):
        with tempfile.TemporaryDirectory() as temp:
            repo = Path(temp).resolve()
            crate = repo / 'writer'
            (crate / 'src').mkdir(parents=True)
            (crate / 'tests').mkdir()
            (crate / 'src/lib.rs').write_text(r'''
#[cfg(test)]
#[path = "../tests/local.rs"]
mod local;
#[cfg_attr(test, path = r#"../../erasure/src/passes.rs"#)]
mod passes;
#[path = "\x2e./../erasure/src/other.rs"]
mod other;
// #[path = "../../erasure/src/comment.rs"]
const TEXT: &str = r#"#[path = "../../erasure/src/string.rs"]"#;
mod inline {
    #[path = "../../tests/local.rs"]
    mod local;
    #[path = "../../../erasure/src/inline.rs"]
    mod external;
}
#[path = "../tests"]
mod relocated {
    #[path = "../../erasure/src/relocated.rs"]
    mod external;
}
''')
            root = dict(src_path=str(crate / 'src/lib.rs'))
            packages = {'rtdb-writer': dict(manifest_path=str(crate / 'Cargo.toml'), targets=[root])}
            self.assertEqual(ideal.path_inversions(packages, repo), {
                ('path', 'writer/src/lib.rs', 'erasure/src/passes.rs'),
                ('path', 'writer/src/lib.rs', 'erasure/src/other.rs'),
                ('path', 'writer/src/lib.rs', 'erasure/src/inline.rs'),
                ('path', 'writer/src/lib.rs', 'erasure/src/relocated.rs'),
            })

    def test_a_deciding_crate_takes_only_approved_libraries(self):
        policy = {'L-sync': {'tokio': ['tx']}, 'L-transport': {'hyper': []}}
        crates = {'rtdb-tx': {'tokio'}, 'rtdb-net': {'hyper', 'tokio'}}
        deciding = {'rtdb-tx', 'rtdb-plan'}
        self.assertEqual(third_party.problems(policy, crates, deciding), [])
        self.assertEqual(third_party.problems(policy, {**crates, 'rtdb-plan': {'hyper', 'left-pad'}}, deciding), [
            'rtdb-plan decides and may not use hyper without an entry in third_party.json',
            'rtdb-plan uses left-pad, which has no premise in third_party.json',
        ])
        self.assertEqual(third_party.problems(policy, {'rtdb-net': {'hyper', 'tokio'}}, deciding), [
            'rtdb-tx does not use tokio: remove it from the entry in third_party.json',
        ])

    def test_third_party_rejects_wildcard_grants(self):
        policy = {'X-1': {'sha2': '*'}}
        self.assertIn('sha2 must list its deciding crates explicitly in third_party.json',
                      third_party.problems(policy, {'rtdb-tx': {'sha2'}}, {'rtdb-tx'}))

    def test_deciding_services_cannot_acquire_ambient_crypto_or_cloud_clients(self):
        policy = {'X-1': {'aws-lc-rs': ['crypto']}, 'L-client': {'aws-sdk-kms': []}}
        for name in 'trust identity database cell log keys store blob grpc flight-sql pgwire adapter-server'.split():
            crate = f'rtdb-{name}'
            wrong = third_party.problems(policy, {'rtdb-crypto': {'aws-lc-rs'}, crate: {'aws-lc-rs', 'aws-sdk-kms'}},
                                         third_party.purity.DECIDING)
            self.assertEqual(len(wrong), 2, crate)

    def test_third_party_reads_what_ships(self):
        dep = lambda name, kind=None, source='registry+https://github.com/rust-lang/crates.io-index': dict(
            name=name, kind=kind, source=source)
        packages = {'rtdb-tx': {'dependencies': [
            dep('sha2'), dep('prost-build', 'build'), dep('proptest', 'dev'), dep('rtdb-value', source=None),
            dep('logkeeper-law', source='git+https://github.com/bijectionhq/logkeeper.git?rev=1'),
        ]}, 'rtdb-value': {'dependencies': []}}
        self.assertEqual(third_party.declared(packages), {'rtdb-tx': {'sha2', 'prost-build'}, 'rtdb-value': set()})


if __name__ == '__main__':
    unittest.main()
