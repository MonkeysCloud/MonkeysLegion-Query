# monkeyslegion-query 2.0.6 — Bug Report

**Audited:** `vendor/monkeyscloud/monkeyslegion-query` after `composer update` (2.0.5 → 2.0.6)
**Date:** 2026-07-27
**Scope:** RelationLoader, EntityHydrator, EntityRepository eager-loading integration

---

## Bug 1 — Single-entity finders don't trigger eager loading

**Severity:** High (makes `->with()` silently useless on the most common finders)

### What's broken

`->with(['author'])` only fires inside `hydrateAll()`, which is used exclusively by
the **collection** finders (`findAll`, `findBy`, `paginate`).

The **single-entity** finders hydrate via `hydrateAndTrack()` directly and never call
`eagerLoad()`:

| Finder | Line | Hydration path | `->with()` works? |
|---|---|---|---|
| `find()` | 164 | `hydrateAndTrack` | ❌ no |
| `findOrFail()` | 189 | → `find()` | ❌ no |
| `findByIds()` | 204 | `hydrateAndTrack` per row | ❌ no |
| `findOneBy()` | 249 | `hydrateAndTrack` | ❌ no |
| `findBy()` | 286 | `hydrateAll` | ✅ yes |
| `findAll()` | 324 | `hydrateAll` | ✅ yes |
| `paginate()` | 348 | `hydrateAll` | ✅ yes |

### Reproduction

```php
// Post has #[ManyToOne] $author.
// This returns a Post whose $author is an id-only stub (or int), NOT a full User.
$post = $repo->with(['author'])->find(42);
$post->author->name;  // Error — $author is an id-only stub, never loaded

// But this works (collection path):
$posts = $repo->with(['author'])->findAll();
echo $posts[0]->author->name; // ✓ "Alice"
```

### Suggested fix

In `EntityRepository`, after `hydrateAndTrack()` in `find()`, `findOrFail()`, `findOneBy()`,
and `findByIds()`, call `eagerLoad()` when `$this->eagerRelations` is non-empty.

Minimal approach — a tiny helper:

```php
private function eagerLoadOne(?object $entity): ?object
{
    if ($entity === null || $this->eagerRelations === []) {
        return $entity;
    }
    $this->relationLoader->load([$entity], $this->eagerRelations, $this->entityClass);
    return $entity;
}
```

Then in each single-entity finder, wrap the result:
`return $this->eagerLoadOne($this->hydrateAndTrack(...));`

For `findByIds`, collect the entities first, then call
`$this->relationLoader->load($entities, $this->eagerRelations, $this->entityClass)`
once (single batch — not per-row).

---

## Bug 2 — Inverse-side OneToOne eager loading silently no-ops

**Severity:** Medium (data silently not loaded; no error, no warning)

### What's broken

`RelationLoader::load()` routes **all** OneToOne to `loadBelongsTo()` (line 81):

```php
match ($meta->relationType) {
    'ManyToOne', 'OneToOne' => $this->loadBelongsTo($entities, $meta),
    'OneToMany', 'ManyToMany' => ...
};
```

`loadBelongsTo()` reads the FK from the **current** entity's relation property
(line 116). This is correct for the **owning** side (which has the FK column), but
**wrong** for the **inverse** side (which has `mappedBy` — the FK lives on the *target*
table, not this one).

The hydrator confirms this asymmetry — it only hydrates a FK column for the owning side
(`EntityHydrator.php:253`: `if ($o2o->mappedBy === null)`). So on the inverse side the
relation property is never initialized, `loadBelongsTo` collects zero FK values, and
returns `[]` without loading anything.

There is **no test** covering inverse-side OneToOne eager loading (the only OneToOne test,
`testEagerLoadOneToOneFullyPopulatesRelation` at line 454, tests the owning side:
`RlProfile->user`).

### Reproduction

```php
// RlUser has the INVERSE side:
//   #[OneToOne(targetEntity: RlProfile::class, mappedBy: 'user')]
//   public ?RlProfile $profile = null;
//
// RlProfile has the OWNING side (user_id FK):
//   #[OneToOne(targetEntity: RlUser::class, inversedBy: 'profile')]
// RlUser:  #[OneToOne(mappedBy: 'user')]  $profile  ← inverse side (no FK)
// RlProfile: #[OneToOne(inversedBy: 'profile')] $user  ← owning side (has user_id)

$users = $userRepo->with(['profile'])->findAll();
$users[0]->profile;  // null — never loaded, silently
foreach ($users as $user) {
    // $user->profile is still null — eager-load silently did nothing
    echo $user->profile?->bio;  // null — profile was never loaded
}
```

### Suggested fix

In `RelationLoader::load()`, distinguish owning vs inverse OneToOne:

```php
'OneToOne' => ($meta->mappedBy !== null)
    ? $this->loadHasOne($entities, $meta)   // inverse side: FK is on target table
    : $this->loadBelongsTo($entities, $meta), // owning side: FK is here
```

Add a `loadHasOne()` method that queries the target table
`WHERE target.{mappedBy}_id IN (parent_ids)` and assigns a single (not array) result
to each parent — essentially `loadHasMany` but assigning one entity instead of an array.

---

## Bug 3 — Eager loading bypasses global scopes (incl. soft deletes)

**Severity:** High (data-integrity / security: soft-deleted rows leak through relations)

### What's broken

`EntityRepository::query()` (line 82-88) applies global scopes — including
`SoftDeletes::applySoftDeleteScope()` which adds `WHERE deleted_at IS NULL`.

But `RelationLoader` constructs **raw** query builders that skip `query()` entirely:

```php
// RelationLoader.php — lines 168, 223, 286
$rows = (new QueryBuilder($this->manager))
    ->from($targetTable)
    ->whereIn($fkColumn, $batch)
    ->get();
```

These raw queries have **no scope application**. So:

- `->with(['author'])` loads soft-deleted authors
- `->with(['comments'])` loads soft-deleted comments
- Any `#[Scope(isGlobal: true)]` on the target entity is ignored

The loader also can't honour `withoutGlobalScope()` / `onlyTrashed()` because it
doesn't have access to the target repository at all (only the connection manager).

### Reproduction

```php
// User uses SoftDeletes. Author #5 was soft-deleted (deleted_at set).
// User #5 is soft-deleted. Post #42 has author_id = 5.
$userRepo->find(5);                              // null (scope applied) ✓
$postRepo->with(['author'])->findAll()[0]->author; // soft-deleted user #5 — scope bypassed ✗
$author = $userRepo->find(5);  // null (excluded by soft-delete scope)

// But eager-load bypasses it:
$post = $postRepo->with(['author'])->findAll();  // or findBy(...)
// $post->author is the SOFT-DELETED user #5 — scope was not applied
```

### Suggested fix

Two options:

**Option A (minimal):** Pass scope metadata to the loader. Have `eagerLoad()` collect
the global scope methods from the **target** repository (via a registry or by
instantiating it), and apply them to the raw QueryBuilder before `->get()`.

**Option B (cleaner):** Give `RelationLoader` access to a repository factory/registry
so it can call `$targetRepo->query()->whereIn(...)` instead of `new QueryBuilder(...)`.
This automatically applies scopes and also enables scope-aware `withTrashed()`.

At minimum, the soft-delete `WHERE deleted_at IS NULL` clause must be applied to all
eager-load queries.

---

## Bug 4 — Test namespace collision breaks query-count test

**Severity:** Low (test-only; does not affect production code)

### What's broken

`testEagerLoadManyToOneIssuedInOneExtraQuery` (line 391) fails with:

```
Error: Call to undefined method Tests\Support\TestConnection::resetQueryCount()
```

**Root cause:** The platform and the package both define `Tests\Support\TestConnection`
in the same namespace:

- Platform: `tests/Support/TestConnection.php` — **lacks** `resetQueryCount()`
- Package:  `vendor/monkeyscloud/monkeyslegion-query/tests/Support/TestConnection.php` — **has** `resetQueryCount()` (line 36)

Both `composer.json` files map `Tests\` → `tests/`. When running the package's test
from the platform's PHPUnit, PHP autoloads the **platform's** `TestConnection` first
(PRS-4 resolution order), which shadows the package's version. The method exists in
the package's class but is never reached.

### Reproduction

```bash
cd services/platform
composer dump-autoload
vendor/bin/phpunit \
  vendor/monkeyscloud/monkeyslegion-query/tests/Unit/Repository/RelationHydrationTest.php \
  --filter testEagerLoadManyToOneIssuedInOneExtraQuery

# Result: Error — Call to undefined method Tests\Support\TestConnection::resetQueryCount()
```

### Suggested fix

Rename the package's test support namespace to avoid collision, e.g.
`Tests\MLQuery\Support\` (update `autoload-dev` in the package's `composer.json`).
Alternatively, add `resetQueryCount()` to the platform's `TestConnection` as a
stopgap — but the namespace collision will bite again on any future divergence.

---

## Summary

| # | Bug | Severity | Where | Fixed in 2.0.6? |
|---|---|---|---|---|
| 1 | Single-entity finders skip eager loading | High | `EntityRepository` find/findOrFail/findByIds/findOneBy | No |
| 2 | Inverse-side OneToOne eager-load no-ops | Medium | `RelationLoader::load` → `loadBelongsTo` | No |
| 3 | Eager loading bypasses soft deletes / global scopes | High | `RelationLoader` raw QueryBuilder (lines 168, 223, 286) | No |
| 4 | Test namespace collision (`TestConnection`) | Low | `tests/Support/` namespace overlap | N/A |

Bugs 1–3 are production bugs in the package. Bug 4 is a test-infrastructure issue.
