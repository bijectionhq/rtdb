"""Fixture tests for the register IAM lint. Run with python3 -I."""

import runpy
import unittest
from pathlib import Path


check = runpy.run_path(str(Path(__file__).with_name("check.py")))["check"]

TABLE = """\
//! | Key | Value | Only writer | Write |
//! | --- | --- | --- | --- |
//! | `name/<pool>/v2/<hh>/<name>` | a name | its pool | CAS |
//! | `member/<pool>/<ring>/<node>` | a member | that member | overwrite and delete |
//! | `due/<pool>/<hh>/<id>` | a timer | its pool | create only and delete |
//! | `due/<cell>/retry/<hh>/<id>` | a retry timer | control | create-only and delete |
//! | `route/<cell>/v2/<hh>/<name>` | a route | control | CAS |
//! | `masking-mark/<domain>/<db>` | a ledger position | its node | CAS |
"""
BUILDERS = {"keys.rs": '''
    format!("name/{pool}/v2/{hh}/{name}");
    format!(
        r#"member/{pool}/{ring}/{node}"#,
    );
    format!("due/{pool}/{hh}/{id}");
    format!("due/{cell}/retry/{hh}/{id}");
    format!("route/{cell}/v2/{hh}/{name}");
    format!("masking-mark/{domain}/{db}");
    // format!("comment/{pool}/{id}");
    /* format!("old-key/{pool}/{id}"); */
'''}
ALLOWLIST = """\
head # Logkeeper owns heads.
hint # Logkeeper owns keeper hints.
due/<cell>/retry/ # Control shares this kind with pool timers.
"""
POLICY = '''
locals {
  multi_pool_registers = ["name"]
  unused_prefix = "name/${unit.pool}/v2/"
  route_prefix = "route/${local.multi_config.cell}/v2/"
  retry_prefix = "due/${local.multi_config.cell}/retry/"

  multi_register_grants = { for key, unit in local.multi_units : key => {
    read = concat(
      [for pool in local.multi_pools : "head/${pool}/"],
      [for kind in ["member", "due"] : "${kind}/${unit.pool}/"],
      ["hint/${local.multi_config.cell}/", "masking-mark/${local.multi_domain}/"],
    )
    swap = [for kind in local.multi_pool_registers : "${kind}/${unit.pool}/v2/"]
  } }
  multi_control_grants = {
    read = [local.route_prefix, local.retry_prefix]
  }
}
resource "aws_s3_bucket_policy" "multi_registers" {
  policy = jsonencode({
    Statement = [
      {
        Sid = "AnotherStatement"
        Resource = ["${local.multi_registers_arn}/name/*"]
      },
      {
        Resource = [for kind in ["name", "due", "route", "masking-mark"] : "${local.multi_registers_arn}/${kind}/*"]
        Sid = "DenyUnconditionalWrites"
        Effect = "Deny"
      },
    ]
  })
}
'''


class CheckTests(unittest.TestCase):
    def test_passing_table_and_policy(self):
        self.assertEqual(check(TABLE, BUILDERS, POLICY, ALLOWLIST), [])

    def test_unused_or_commented_prefix_and_deny_do_not_count_as_grants(self):
        policy = POLICY.replace('["name"]', '[] # "name/${unit.pool}/v2/"')
        self.assertEqual(check(TABLE, BUILDERS, policy, ALLOWLIST), ["name/<pool>/v2/ has no IAM grant"])

    def test_old_route_prefix_cannot_grant_hashed_routes(self):
        policy = POLICY.replace('"route/${local.multi_config.cell}/v2/"', '"route/${local.multi_config.cell}/"')
        self.assertEqual(check(TABLE, BUILDERS, policy, ALLOWLIST), [
            "route/<cell>/v2/ has no IAM grant",
            "route/ must grant only its versioned hash layout",
        ])

    def test_a_grant_without_a_register(self):
        policy = POLICY.replace('"masking-mark/${local.multi_domain}/"', '"masking-mark/${local.multi_domain}/", "extra/${unit.pool}/"')
        self.assertEqual(check(TABLE, BUILDERS, policy, ALLOWLIST), ["extra/ has an IAM grant but no registers.rs table row"])

    def test_a_cas_kind_requires_deny_in_the_named_statement(self):
        policy = POLICY.replace('["name", "due",', '["due",')
        self.assertEqual(check(TABLE, BUILDERS, policy, ALLOWLIST), ["name/ is missing from DenyUnconditionalWrites"])

    def test_a_create_only_kind_requires_deny(self):
        policy = POLICY.replace('["name", "due",', '["name",')
        self.assertEqual(check(TABLE, BUILDERS, policy, ALLOWLIST), ["due/ is missing from DenyUnconditionalWrites"])

    def test_a_scope_mismatch(self):
        policy = POLICY.replace('local.multi_pool_registers : "${kind}/${unit.pool}/v2/"',
                                'local.multi_pool_registers : "${kind}/${local.multi_config.cell}/v2/"')
        self.assertEqual(check(TABLE, BUILDERS, policy, ALLOWLIST), ["name/<cell>/v2/ has an IAM grant but is declared pool-scoped"])

    def test_a_correct_grant_does_not_hide_an_extra_grant_in_the_wrong_scope(self):
        policy = POLICY.replace('"hint/${local.multi_config.cell}/"', '"name/${local.multi_config.cell}/v2/"')
        self.assertEqual(check(TABLE, BUILDERS, policy, ALLOWLIST), ["name/<cell>/v2/ has an IAM grant but is declared pool-scoped"])

    def test_a_cell_retry_subprefix_does_not_grant_pool_timers(self):
        policy = POLICY.replace('["member", "due"]', '["member"]')
        self.assertEqual(check(TABLE, BUILDERS, policy, ALLOWLIST), ["due/<pool>/ has no IAM grant"])

    def test_allowing_cell_retries_does_not_allow_the_whole_cell_due_prefix(self):
        policy = POLICY.replace('"due/${local.multi_config.cell}/retry/"', '"due/${local.multi_config.cell}/"')
        self.assertEqual(check(TABLE, BUILDERS, policy, ALLOWLIST), [
            "due/<cell>/retry/ has no IAM grant",
            "due/<cell>/ has an IAM grant but is declared pool-scoped",
        ])

    def test_a_key_builder_requires_a_table_row(self):
        builders = {**BUILDERS, "extra.rs": 'format!("extra/{pool}/{db}")'}
        self.assertEqual(check(TABLE, builders, POLICY, ALLOWLIST), ["extra.rs: extra/ key builder has no registers.rs table row"])

    def test_each_allowlist_entry_requires_a_reason(self):
        with self.assertRaisesRegex(ValueError, "give a # reason"):
            check(TABLE, BUILDERS, POLICY, "head\n")


if __name__ == "__main__":
    unittest.main()
