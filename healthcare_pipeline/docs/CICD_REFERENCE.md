# CI/CD reference: Databricks bundles + GitHub Actions

Reusable blueprint. **dev → tst → prd**. One bundle, one target per environment, **build once, deploy many**. SP = service principal. Static image: [cicd_diagram.png](cicd_diagram.png).

```mermaid
flowchart TB
  subgraph W["1 · Work branches"]
    F["feature/* · bugfix/*<br/>cut from dev"]
    H["hotfix/*<br/>cut from prd"]
  end

  subgraph CI["2 · CI · ci.yml · every PR into dev / tst / prd · parallel required checks"]
    direction LR
    C1["branch-policy<br/>source branch allowed?"]
    C2["lint + unit tests<br/>ruff · pytest"]
    C3["bundle validate<br/>-t = PR base branch"]
    C4["CodeQL<br/>security scan"]
    C1 ~~~ C2 ~~~ C3 ~~~ C4
  end

  subgraph G["3 · Env branches · rulesets: PR only · required checks · no force push"]
    D["dev<br/>squash or merge"]
    T["tst<br/>merge commit · up to date"]
    P["prd<br/>merge commit · up to date"]
  end

  subgraph CD["4 · CD · cd.yml · runs on push = merged PR"]
    T1["tst: validate → deploy"]
    T2["if tst: bundle run job<br/>smoke test · fail = red"]
    P0["prd Environment<br/>reviewer approves"]
    P1["prd: validate → deploy<br/>no job run"]
  end

  subgraph X["5 · Databricks targets"]
    X1["dev · development mode<br/>manual deploy · user · paused"]
    X2["tst · production mode<br/>SP owns + runs · paused"]
    X3["prd · production mode<br/>SP owns + runs · UNPAUSED"]
  end

  S["Service principal · OAuth M2M<br/>GitHub secrets: HOST · CLIENT_ID · CLIENT_SECRET"]

  F -->|PR| CI
  H -->|PR| CI
  CI -->|"all checks green → merge"| D
  D -->|"PR dev → tst"| T
  T -->|"PR tst → prd"| P
  H -.->|"hotfix PR → prd, then same branch → tst + dev"| P
  T -->|push| T1
  T1 --> T2
  T2 --> X2
  P -->|push| P0
  P0 --> P1
  P1 --> X3
  F -.->|"manual: bundle deploy -t dev"| X1
  S -.->|auth| CI
  S -.->|auth| CD

  classDef work fill:#fff4d6,stroke:#c99a00
  classDef ci fill:#dbeafe,stroke:#2563eb
  classDef br fill:#ede9fe,stroke:#7c3aed
  classDef cd fill:#dcfce7,stroke:#16a34a
  classDef prd fill:#fee2e2,stroke:#dc2626
  classDef sp fill:#f3f4f6,stroke:#374151
  class F,H work
  class C1,C2,C3,C4 ci
  class D,T br
  class T1,T2,X1,X2 cd
  class P,P0,P1,X3 prd
  class S sp
```

| Event | Workflow | Steps | Gate |
|---|---|---|---|
| PR into dev / tst / prd | CI | branch-policy · lint/test · `validate -t <base>` · CodeQL | rulesets: required checks |
| Merge into dev | CI | same checks on merged code | none; dev deploys by hand |
| Merge into tst | CD | `validate` → `deploy` → `bundle run <job>` | smoke job must succeed |
| Merge into prd | CD | approval → `validate` → `deploy` | Environment reviewer |
| Hotfix merged into prd | CD (prd) | then PR **same** `hotfix/*` → tst and dev | back-merge mandatory |

<div style="page-break-after: always;"></div>

## 1 · Branches
| Branch | Cut from | PR into | Merge | Use |
|---|---|---|---|---|
| `feature/<ticket>-<desc>` | dev | dev | squash | new work |
| `bugfix/<ticket>-<desc>` | dev | dev | squash | non-urgent fix, normal promotion |
| `hotfix/<ticket>-<desc>` | **prd** | prd → tst → dev | merge commit | prd broken now |
| `dev` · `tst` · `prd` | – | PR only | promotions: **merge commit** (squash → branches drift) | long-lived; name = bundle target |

## 2 · Rulesets (one target pattern per branch)
| Rule | dev | tst | prd |
|---|---|---|---|
| PR required · no direct push · empty bypass list | ✅ | ✅ | ✅ |
| Approvals (working alone: 0) | 1 | 1 | 2 + CODEOWNERS |
| Required checks: branch-policy · test · validate · CodeQL | ✅ | ✅ | ✅ |
| Up to date before merge | – | ✅ | ✅ |
| Block force push + deletion · resolve conversations | ✅ | ✅ | ✅ |
| Allowed sources (`branch-policy` job) | `feature/` `bugfix/` `hotfix/` | `dev` `hotfix/` | `tst` `hotfix/` |

## 3 · Workflows
| | CI · `ci.yml` | CD · `cd.yml` |
|---|---|---|
| Trigger | PR → dev/tst/prd · push → dev · `paths:` filter | push → tst/prd · `workflow_dispatch` |
| Target | `base_ref` (PR) / `ref_name` (push) | `ref_name` |
| Steps | branch-policy · lint/test · validate · CodeQL | validate · deploy · `if: tst` run smoke job |
| Gate | required checks | prd Environment: reviewers · prd branch only · no admin bypass |
| Concurrency | cancel old runs: OK | per environment, never cancel |
| Security | `permissions: contents: read` · branch names via `env:` (injection) · pinned actions | same + per-environment secrets |
| Rollback | – | redeploy the previous commit or tag |

## 4 · Bundle targets (`databricks.yml`)
| | dev | tst | prd |
|---|---|---|---|
| `mode` · deployed by | development · engineer | production · CD as SP | production · CD as SP + approval |
| `root_path` | per user (default) | **fixed**, SP home | **fixed**, SP home |
| `run_as` · owner | user | SP | SP |
| Variables | catalog dev · trigger PAUSED | catalog tst · PAUSED | catalog prd · **UNPAUSED** |
| `presets.tags` · `permissions` | `environment: <target>` · SP + team `CAN_MANAGE`, readers `CAN_VIEW` | ← same | ← same |

## 5 · Identity, access, setup order
- SP per environment (minimum one for CD) · OAuth M2M secret rotated every 90 days, or OIDC federation (no secret)
- SP: only its environment's catalog + warehouse `CAN_USE` · SP **owns** tst/prd jobs · people: **read-only** in prd
- Catalogs and Volumes are set up separately from code (Terraform or setup scripts)
- **Order:** SP + secret → GitHub secrets → grants → targets → env infra → `ci.yml` → rulesets (after each check has run once) → Environments → `cd.yml` → negative tests

## 6 · Gotchas
| Symptom | Fix |
|---|---|
| Deploy creates a second job | fixed `root_path`; `bundle destroy` *before* changing it |
| 403 "only admins can change the owner" | job created by a person → transfer ownership to the SP |
| Merge allowed despite a red check | ruleset target `"tst, prd"` = one literal name → one pattern per branch |
| PR stuck "waiting for CodeQL" | code scanning rule without CodeQL set up |
| No approval prompt | reviewer not saved, or admin bypass on |

**Test every control negatively:** direct push, wrong source branch and unapproved prd deploy must all **fail**.
