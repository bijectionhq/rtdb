"""Fixture and mutant tests for the narrowed registers-iam check. Run with python3 -I."""

import runpy
import unittest
from pathlib import Path


MODULE = runpy.run_path(str(Path(__file__).with_name("check.py")))
check = MODULE["check"]
selftest = MODULE["selftest"]
repo_sources = MODULE["repo_sources"]

REGISTER = """\
impl ScopeKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pool => "pool",
            Self::Cell => "cell",
            Self::Domain => "domain",
        }
    }
}

impl GrantClass {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CellCreateOnly => "cell-create",
            Self::CellMutable => "cell-mutable",
            Self::CellAdmin => "cell-admin",
            Self::PoolCreateOnly => "pool-create",
        }
    }
}

impl RegisterFamily {
    pub const fn new(
        scope_kind: ScopeKind,
        grant_class: GrantClass,
        write_discipline: WriteDiscipline,
        owner: Owner,
        family: &'static str,
        format: u32,
    ) -> Self {
        Self { scope_kind, grant_class, write_discipline, owner, family, format }
    }

    fn base(self, scope: &str) -> Result<String> {
        let base = format!(
            "rtdb/{}/{}/{}/{}/{}",
            self.scope_kind.as_str(),
            scope,
            self.grant_class.as_str(),
            self.owner.as_str(),
            self.family,
        );
        Ok(base)
    }
}
"""

RECORDS = """\
impl ControlFamily {
    pub const fn create_only(
        scope: CreateOnlyScope,
        write_discipline: WriteDiscipline,
        family: &'static str,
        format: u32,
    ) -> RegisterFamily {
        let (scope_kind, grant_class) = match scope {
            CreateOnlyScope::Cell => (ScopeKind::Cell, GrantClass::CellCreateOnly),
            CreateOnlyScope::Pool => (ScopeKind::Pool, GrantClass::PoolCreateOnly),
        };
        RegisterFamily::new(scope_kind, grant_class, write_discipline, OWNER, family, format)
    }

    pub const fn declaration(self) -> RegisterFamily {
        match self {
            Self::Route => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CasThenDelete, "route", 1),
            Self::NameBinding => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateThenDelete, "name-binding", 1),
            Self::CensusFence => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellMutable, WriteDiscipline::CasThenDelete, OWNER, "census-fence", 1),
        }
    }
}
"""

POLICY = '''\
locals {
  multi_cell                     = local.multi_services ? local.multi_config.cell : ""
  multi_node_register_principals = [for key in keys(local.multi_node_units) : aws_iam_role.multi[key].arn]
  multi_node_protected_classes = local.multi_services ? [
    "${local.multi_registers_arn}/rtdb/cell/${local.multi_cell}/cell-create/*",
    "${local.multi_registers_arn}/rtdb/cell/${local.multi_cell}/cell-admin/*",
  ] : []

  multi_register_statements = { for key, unit in local.multi_units : key => (
    unit.role == "node" ? [
      {
        Sid      = "NodeCellCreateRead"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = "${local.multi_registers_arn}/rtdb/cell/${local.multi_cell}/cell-create/*"
      },
      {
        Sid       = "NodeCellCreateWrite"
        Effect    = "Allow"
        Action    = "s3:PutObject"
        Resource  = "${local.multi_registers_arn}/rtdb/cell/${local.multi_cell}/cell-create/*"
        Condition = { StringEquals = { "s3:if-none-match" = "*" } }
      },
      {
        Sid      = "NodeCellMutableAccess"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = "${local.multi_registers_arn}/rtdb/cell/${local.multi_cell}/cell-mutable/*"
      },
    ] : []
  ) }
}

resource "aws_s3_bucket_policy" "multi_registers" {
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "DenyUnconditionalWrites"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:PutObject"
        Resource  = ["${local.multi_registers_arn}/rtdb/*", "${local.multi_registers_arn}/head/*"]
        Condition = { Null = { "s3:if-none-match" = "true", "s3:if-match" = "true" } }
      },
      {
        Sid       = "DenyNodeCellProtectedCompareAndSet"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:PutObject"
        Resource  = local.multi_node_protected_classes
        Condition = {
          ArnEquals = { "aws:PrincipalArn" = local.multi_node_register_principals }
          Null      = { "s3:if-match" = "false" }
        }
      },
      {
        Sid       = "DenyNodeCellProtectedDelete"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
        Resource  = local.multi_node_protected_classes
        Condition = { ArnEquals = { "aws:PrincipalArn" = local.multi_node_register_principals } }
      },
    ]
  })
}

resource "aws_iam_role_policy" "multi_registers" {
  for_each = local.multi_units
  policy   = jsonencode({ Version = "2012-10-17", Statement = local.multi_register_statements[each.key] })
}
'''


class RegistersIamTest(unittest.TestCase):
    def test_valid_fixture_passes(self):
        self.assertEqual(check(RECORDS, REGISTER, POLICY), [])

    def test_real_repo_passes_and_selftest_kills_all_three_mutants(self):
        root = Path(__file__).resolve().parents[2]
        records, register, policy = repo_sources(root)
        self.assertEqual(check(records, register, policy), [])
        selftest(records, register, policy)

    def test_mutant_route_reclassed_mutable_is_killed(self):
        mutated = RECORDS.replace(
            'Self::Route => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CasThenDelete, "route", 1),',
            'Self::Route => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellMutable, WriteDiscipline::CasThenDelete, OWNER, "route", 1),',
        )
        problems = check(mutated, REGISTER, POLICY)
        self.assertTrue(any("ControlFamily::Route" in p and "CellMutable" in p for p in problems), problems)

    def test_mutant_route_reclassed_admin_is_killed(self):
        mutated = RECORDS.replace(
            'Self::Route => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CasThenDelete, "route", 1),',
            'Self::Route => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellAdmin, WriteDiscipline::CasThenDelete, OWNER, "route", 1),',
        )
        problems = check(mutated, REGISTER, POLICY)
        self.assertTrue(any("ControlFamily::Route" in p and "CellAdmin" in p for p in problems), problems)

    def test_mutant_name_binding_reclassed_mutable_is_killed(self):
        mutated = RECORDS.replace(
            'Self::NameBinding => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateThenDelete, "name-binding", 1),',
            'Self::NameBinding => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellMutable, WriteDiscipline::CreateThenDelete, OWNER, "name-binding", 1),',
        )
        problems = check(mutated, REGISTER, POLICY)
        self.assertTrue(any("ControlFamily::NameBinding" in p and "CellMutable" in p for p in problems), problems)

    def test_mutant_create_only_constructor_weakened_is_killed(self):
        mutated = RECORDS.replace(
            "CreateOnlyScope::Cell => (ScopeKind::Cell, GrantClass::CellCreateOnly),",
            "CreateOnlyScope::Cell => (ScopeKind::Cell, GrantClass::CellMutable),",
        )
        problems = check(mutated, REGISTER, POLICY)
        self.assertTrue(any("ControlFamily::create_only" in p for p in problems), problems)

    def test_mutant_register_family_grant_class_string_changed_is_killed(self):
        mutated = REGISTER.replace('Self::CellCreateOnly => "cell-create",', 'Self::CellCreateOnly => "cell-mutable",')
        problems = check(RECORDS, mutated, POLICY)
        self.assertTrue(any("GrantClass::CellCreateOnly" in p for p in problems), problems)

    def test_mutant_deny_cas_removed_is_killed(self):
        mutated = POLICY.replace("DenyNodeCellProtectedCompareAndSet", "OtherSid")
        problems = check(RECORDS, REGISTER, mutated)
        self.assertTrue(any("DenyNodeCellProtectedCompareAndSet" in p for p in problems), problems)

    def test_mutant_deny_delete_removed_is_killed(self):
        mutated = POLICY.replace("DenyNodeCellProtectedDelete", "OtherSid")
        problems = check(RECORDS, REGISTER, mutated)
        self.assertTrue(any("DenyNodeCellProtectedDelete" in p for p in problems), problems)

    def test_mutant_create_condition_dropped_is_killed(self):
        mutated = POLICY.replace(
            '        Condition = { StringEquals = { "s3:if-none-match" = "*" } }\n',
            "",
        )
        problems = check(RECORDS, REGISTER, mutated)
        self.assertTrue(any("NodeCellCreateWrite" in p for p in problems), problems)

    def test_mutant_create_condition_replaced_with_if_match_is_killed(self):
        mutated = POLICY.replace(
            'Condition = { StringEquals = { "s3:if-none-match" = "*" } }',
            'Condition = { Null = { "s3:if-match" = "false" } }',
        )
        problems = check(RECORDS, REGISTER, mutated)
        self.assertTrue(any("NodeCellCreateWrite" in p for p in problems), problems)

    def test_mutant_extra_unconditional_node_write_over_cell_create_is_killed(self):
        mutated = POLICY.replace(
            '      {\n        Sid      = "NodeCellMutableAccess"',
            '''      {
        Sid      = "NodeCellBypass"
        Effect   = "Allow"
        Action   = "s3:PutObject"
        Resource = "${local.multi_registers_arn}/rtdb/cell/${local.multi_cell}/*"
      },
      {
        Sid      = "NodeCellMutableAccess"''',
        )
        problems = check(RECORDS, REGISTER, mutated)
        self.assertTrue(any("NodeCellBypass" in p for p in problems), problems)

    def test_mutant_protected_classes_drops_cell_create_is_killed(self):
        mutated = POLICY.replace(
            '    "${local.multi_registers_arn}/rtdb/cell/${local.multi_cell}/cell-create/*",\n',
            "",
        )
        problems = check(RECORDS, REGISTER, mutated)
        self.assertTrue(any("multi_node_protected_classes" in p for p in problems), problems)


if __name__ == "__main__":
    unittest.main()
