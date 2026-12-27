<?php

declare(strict_types=1);

namespace Tests\MLQuery\Unit\Repository;

use MonkeysLegion\Entity\Attributes\Entity;
use MonkeysLegion\Entity\Attributes\Field;
use MonkeysLegion\Entity\Attributes\ManyToMany;
use MonkeysLegion\Entity\Attributes\ManyToOne;
use MonkeysLegion\Entity\Attributes\OneToMany;
use MonkeysLegion\Entity\Attributes\OneToOne;
use MonkeysLegion\Query\Query\QueryBuilder;
use MonkeysLegion\Query\Repository\EntityHydrator;
use MonkeysLegion\Query\Repository\EntityRepository;
use MonkeysLegion\Query\Repository\IdentityMap;
use MonkeysLegion\Query\Repository\RelationLoader;
use MonkeysLegion\Query\Repository\SoftDeletes;
use PDO;
use PHPUnit\Framework\TestCase;
use Tests\MLQuery\Support\TestConnection;
use Tests\MLQuery\Support\TestConnectionManager;

// ── Fixtures ──────────────────────────────────────────────────────────────────

#[Entity(table: 'rl_countries')]
class RlCountry
{
    #[Field(type: 'integer')]
    public int $id;

    #[Field(type: 'string')]
    public string $name;
}

// Branch B: NO companion _id — purely typed relation prop (the issue.md scenario)
#[Entity(table: 'rl_cities')]
class RlCity
{
    #[Field(type: 'integer')]
    public int $id;

    #[Field(type: 'string')]
    public string $name;

    #[ManyToOne(targetEntity: RlCountry::class, inversedBy: 'cities')]
    public RlCountry $country; // strictly typed — no $country_id companion
}

// Branch A: HAS companion _id — the main bug from the issue report
#[Entity(table: 'rl_posts')]
class RlPost
{
    #[Field(type: 'integer')]
    public int $id;

    #[Field(type: 'string')]
    public string $title;

    #[ManyToOne(targetEntity: RlCity::class, inversedBy: 'posts')]
    public RlCity $city; // strictly typed

    #[Field(type: 'integer')]
    public ?int $city_id = null; // companion scalar — branch A triggers for city

    #[OneToMany(targetEntity: RlTag::class, mappedBy: 'post')]
    public array $tags = [];
}

#[Entity(table: 'rl_tags')]
class RlTag
{
    #[Field(type: 'integer')]
    public int $id;

    #[Field(type: 'string')]
    public string $label;

    #[ManyToOne(targetEntity: RlPost::class, inversedBy: 'tags')]
    public RlPost|int $post; // union-typed — branch B path but accepts int
}

// OneToOne: profile belongs to user
#[Entity(table: 'rl_users')]
class RlUser
{
    #[Field(type: 'integer')]
    public int $id;

    #[Field(type: 'string')]
    public string $name;

    #[OneToOne(targetEntity: RlProfile::class, mappedBy: 'user')]
    public ?RlProfile $profile = null;

    #[OneToMany(targetEntity: RlPost::class, mappedBy: 'author')]
    public array $posts = [];
}

#[Entity(table: 'rl_profiles')]
class RlProfile
{
    #[Field(type: 'integer')]
    public int $id;

    #[Field(type: 'string')]
    public string $bio;

    #[OneToOne(targetEntity: RlUser::class, inversedBy: 'profile')]
    public RlUser $user;

    #[Field(type: 'integer')]
    public ?int $user_id = null;
}

// ManyToMany: posts ↔ categories via pivot
#[Entity(table: 'rl_categories')]
class RlCategory
{
    #[Field(type: 'integer')]
    public int $id;

    #[Field(type: 'string')]
    public string $slug;

    #[ManyToMany(targetEntity: RlPost::class, mappedBy: 'categories')]
    public array $posts = [];
}

// ── Repositories ──────────────────────────────────────────────────────────────

class RlPostRepo extends EntityRepository
{
    protected string $table = 'rl_posts';
    protected string $entityClass = RlPost::class;
}

class RlCityRepo extends EntityRepository
{
    protected string $table = 'rl_cities';
    protected string $entityClass = RlCity::class;
}

class RlUserRepo extends EntityRepository
{
    protected string $table = 'rl_users';
    protected string $entityClass = RlUser::class;
}

class RlProfileRepo extends EntityRepository
{
    protected string $table = 'rl_profiles';
    protected string $entityClass = RlProfile::class;
}

// Scoped / SoftDelete test classes
#[Entity(table: 'rl_scoped_authors')]
class RlScopedAuthor
{
    #[Field(type: 'integer')]
    public int $id;

    #[Field(type: 'string')]
    public string $name;

    #[Field(type: 'string')]
    public ?string $deleted_at = null;
}

#[Entity(table: 'rl_scoped_posts')]
class RlScopedPost
{
    #[Field(type: 'integer')]
    public int $id;

    #[Field(type: 'string')]
    public string $title;

    #[Field(type: 'integer')]
    public int $author_id;

    #[ManyToOne(targetEntity: RlScopedAuthor::class)]
    public RlScopedAuthor|int $author;
}

class RlScopedAuthorRepo extends EntityRepository
{
    use SoftDeletes;
    protected string $table = 'rl_scoped_authors';
    protected string $entityClass = RlScopedAuthor::class;
}

class RlScopedPostRepo extends EntityRepository
{
    protected string $table = 'rl_scoped_posts';
    protected string $entityClass = RlScopedPost::class;
}

// ── Test ──────────────────────────────────────────────────────────────────────

/**
 * Comprehensive regression suite for EntityHydrator relation hydration and
 * RelationLoader eager-loading across all four relation types.
 *
 * Covers the issue reported in issue.md:
 *   ManyToOne hydration left the relation property uninitialized when a companion
 *   _id scalar existed (branch A), so RelationLoader::loadBelongsTo() could not
 *   collect the FK and ->with() was silently a no-op.
 */
final class RelationHydrationTest extends TestCase
{
    private PDO $pdo;
    private TestConnectionManager $manager;
    private EntityHydrator $hydrator;

    protected function setUp(): void
    {
        EntityHydrator::clearCache();
        RelationLoader::clearCache();
        QueryBuilder::clearStatementCache();

        $this->pdo = new PDO('sqlite::memory:');
        $this->pdo->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);

        $this->pdo->exec('
            CREATE TABLE rl_countries (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL);
            CREATE TABLE rl_cities    (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, country_id INTEGER);
            CREATE TABLE rl_users     (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL);
            CREATE TABLE rl_profiles  (id INTEGER PRIMARY KEY AUTOINCREMENT, bio TEXT NOT NULL, user_id INTEGER);
            CREATE TABLE rl_posts     (id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT NOT NULL, city_id INTEGER, author_id INTEGER);
            CREATE TABLE rl_tags      (id INTEGER PRIMARY KEY AUTOINCREMENT, label TEXT NOT NULL, post_id INTEGER);
            CREATE TABLE rl_categories(id INTEGER PRIMARY KEY AUTOINCREMENT, slug TEXT NOT NULL);
            CREATE TABLE rl_category_rl_post (rl_category_id INTEGER, rl_post_id INTEGER);
            CREATE TABLE rl_scoped_authors (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, deleted_at TEXT DEFAULT NULL);
            CREATE TABLE rl_scoped_posts (id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT NOT NULL, author_id INTEGER);
        ');

        // Countries
        $this->pdo->exec("INSERT INTO rl_countries (name) VALUES ('France')");   // id=1
        $this->pdo->exec("INSERT INTO rl_countries (name) VALUES ('Germany')");  // id=2

        // Cities
        $this->pdo->exec("INSERT INTO rl_cities (name, country_id) VALUES ('Paris', 1)");   // id=1
        $this->pdo->exec("INSERT INTO rl_cities (name, country_id) VALUES ('Berlin', 2)");  // id=2

        // Users
        $this->pdo->exec("INSERT INTO rl_users (name) VALUES ('Alice')");  // id=1
        $this->pdo->exec("INSERT INTO rl_users (name) VALUES ('Bob')");    // id=2

        // Profiles
        $this->pdo->exec("INSERT INTO rl_profiles (bio, user_id) VALUES ('Alice bio', 1)"); // id=1
        $this->pdo->exec("INSERT INTO rl_profiles (bio, user_id) VALUES ('Bob bio',   2)"); // id=2

        // Posts (city_id is the companion_id branch-A field)
        $this->pdo->exec("INSERT INTO rl_posts (title, city_id) VALUES ('Post 1', 1)"); // id=1
        $this->pdo->exec("INSERT INTO rl_posts (title, city_id) VALUES ('Post 2', 1)"); // id=2
        $this->pdo->exec("INSERT INTO rl_posts (title, city_id) VALUES ('Post 3', 2)"); // id=3

        // Tags
        $this->pdo->exec("INSERT INTO rl_tags (label, post_id) VALUES ('php',    1)"); // id=1
        
        // Scoped / Soft delete data
        $this->pdo->exec("INSERT INTO rl_scoped_authors (name, deleted_at) VALUES ('Active Author', NULL)"); // id=1
        $this->pdo->exec("INSERT INTO rl_scoped_authors (name, deleted_at) VALUES ('Soft Deleted Author', '2026-07-27 12:00:00')"); // id=2

        $this->pdo->exec("INSERT INTO rl_scoped_posts (title, author_id) VALUES ('Post 1', 1)"); // id=1
        $this->pdo->exec("INSERT INTO rl_scoped_posts (title, author_id) VALUES ('Post 2', 2)"); // id=2
        $this->pdo->exec("INSERT INTO rl_tags (label, post_id) VALUES ('orm',    1)"); // id=2
        $this->pdo->exec("INSERT INTO rl_tags (label, post_id) VALUES ('berlin', 3)"); // id=3

        // Categories
        $this->pdo->exec("INSERT INTO rl_categories (slug) VALUES ('tech')");    // id=1
        $this->pdo->exec("INSERT INTO rl_categories (slug) VALUES ('travel')");  // id=2

        // Pivot
        $this->pdo->exec("INSERT INTO rl_category_rl_post (rl_category_id, rl_post_id) VALUES (1, 1)");
        $this->pdo->exec("INSERT INTO rl_category_rl_post (rl_category_id, rl_post_id) VALUES (2, 1)");
        $this->pdo->exec("INSERT INTO rl_category_rl_post (rl_category_id, rl_post_id) VALUES (1, 3)");

        $this->manager = new TestConnectionManager(new TestConnection($this->pdo));
        $this->hydrator = new EntityHydrator();
    }

    protected function tearDown(): void
    {
        EntityRepository::clearRepositories();
    }

    public function testLoadMissingBatchesUnloadedParentsAndPreservesLoadedCollections(): void
    {
        $repo = new RlPostRepo($this->manager);
        $first = $repo->with(['tags'])->findOrFail(1);
        $first->tags = []; // A local change to a relation already loaded by the clone.
        $posts = [1 => $first, 2 => $repo->findOrFail(2), 3 => $repo->findOrFail(3)];
        $reads = $this->manager->reads;

        self::assertSame($posts, $repo->loadMissing($posts, ['tags', 'unknown']));
        self::assertSame(1, $this->manager->reads - $reads, 'Both missing collections use one read');
        self::assertSame([], $first->tags, 'Do not overwrite an already loaded collection');
        self::assertSame([], $posts[2]->tags);
        self::assertSame('berlin', $posts[3]->tags[0]->label);

        $reads = $this->manager->reads;
        $repo->loadMissing($posts, ['tags']);
        self::assertSame($reads, $this->manager->reads, 'An empty result is still loaded');

        $repo->load($first, ['tags']);
        self::assertCount(2, $first->tags, 'Explicit load still reloads the relation');
        $reads = $this->manager->reads;
        self::assertSame($first, $repo->loadMissing($first, ['tags']));
        self::assertSame($reads, $this->manager->reads, 'Explicit load also records load state');
    }

    public function testRefreshInvalidatesOnlyTheRefreshedObjectsRelations(): void
    {
        $repo = new RlPostRepo($this->manager);
        $eager = $repo->with(['tags', 'city']);
        $post = $eager->findOrFail(1);
        $other = $eager->findOrFail(3);
        self::assertCount(2, $post->tags);
        self::assertSame('Paris', $post->city->name);
        $other->tags = []; // Must not be overwritten when loading missing relations.

        $this->pdo->exec("INSERT INTO rl_cities (id, name, country_id) VALUES (3, 'Lyon', 1)");
        $this->pdo->exec('UPDATE rl_posts SET city_id = 3 WHERE id = 1');
        self::assertSame($post, $repo->refresh($post));
        self::assertSame([], $post->tags);

        $reads = $this->manager->reads;
        $eager->loadMissing([$post, $other], ['tags', 'city']);
        self::assertSame(2, $this->manager->reads - $reads);
        self::assertCount(2, $post->tags);
        self::assertSame('Lyon', $post->city->name);
        self::assertSame([], $other->tags);

        $reads = $this->manager->reads;
        $repo->loadMissing([$post, $other], ['tags', 'city']);
        self::assertSame($reads, $this->manager->reads);
    }

    public function testLoadMissingBatchesNestedRelationsAcrossLoadedAndUnloadedAncestors(): void
    {
        $repo = new RlPostRepo($this->manager);
        $first = $repo->with(['city'])->findOrFail(1);
        $paris = $first->city;
        $paris->name = 'Local name';
        $posts = [$first, $repo->findOrFail(2), $repo->findOrFail(3), $first];
        $reads = $this->manager->reads;

        $repo->loadMissing($posts, ['city.country', 'city', 'city.country']);

        self::assertSame(2, $this->manager->reads - $reads, 'One city read and one country read');
        self::assertSame($paris, $first->city);
        self::assertSame($paris, $posts[1]->city, 'Reuse the identity map for the same FK');
        self::assertSame('Local name', $paris->name);
        self::assertSame('France', $paris->country->name);
        self::assertSame('Germany', $posts[2]->city->country->name);

        $reads = $this->manager->reads;
        $repo->loadMissing($posts, ['city.country']);
        self::assertSame($reads, $this->manager->reads);
    }

    public function testLoadMissingFollowsLoadedCollectionsThroughMultipleNestedLevels(): void
    {
        $repo = new RlPostRepo($this->manager);
        $post = $repo->with(['tags'])->findOrFail(1);
        $tags = $post->tags;
        self::assertSame(1, $tags[0]->post, 'A scalar FK is not loaded');
        $reads = $this->manager->reads;

        $repo->loadMissing($post, ['tags.post.city.country', 'tags.post.tags', 'tags.post.city']);

        self::assertSame(2, $this->manager->reads - $reads, 'Only city and country are queried');
        self::assertSame($tags, $post->tags);
        foreach ($tags as $tag) {
            self::assertSame($post, $tag->post);
            self::assertSame('France', $tag->post->city->country->name);
        }
    }

    public function testLoadMissingPreservesOwningOneToOneAndTracksNullInverseResult(): void
    {
        $this->pdo->exec('DELETE FROM rl_profiles WHERE id = 2');
        $profiles = new RlProfileRepo($this->manager);
        $profile = $profiles->findOrFail(1);
        $profiles->loadMissing($profile, ['user.profile']);
        self::assertSame('Alice', $profile->user->name);
        self::assertSame($profile, $profile->user->profile);

        $users = new RlUserRepo($this->manager);
        $bob = $users->findOrFail(2);
        $reads = $this->manager->reads;
        $users->loadMissing($bob, ['profile.user']);
        $users->loadMissing($bob, ['profile.user']);
        self::assertSame(1, $this->manager->reads - $reads);
        self::assertNull($bob->profile);
    }

    public function testLoadMissingDoesNotRetryAScopedOutTarget(): void
    {
        $repo = new RlScopedPostRepo($this->manager);
        new RlScopedAuthorRepo($this->manager);
        $posts = $repo->findAll();
        $reads = $this->manager->reads;

        $repo->loadMissing($posts, ['author']);
        $repo->loadMissing($posts, ['author']);

        self::assertSame(1, $this->manager->reads - $reads);
        self::assertSame('Active Author', $posts[0]->author->name);
        self::assertSame(2, $posts[1]->author, 'A scoped-out FK keeps its original representation');
    }

    public function testLoadMissingTracksEmptyManyToManyLookup(): void
    {
        $repo = new class ($this->manager) extends EntityRepository {
            protected string $table = 'rl_categories';
            protected string $entityClass = RlCategory::class;
        };
        $this->pdo->exec('DELETE FROM rl_category_rl_post WHERE rl_category_id = 2');
        $categories = $repo->findAll();
        $reads = $this->manager->reads;
        $repo->loadMissing($categories, ['posts']);
        self::assertSame(2, $this->manager->reads - $reads, 'One pivot read and one target read');
        self::assertCount(2, $categories[0]->posts);
        self::assertSame([], $categories[1]->posts);

        $repo->clear();
        $reads = $this->manager->reads;
        $repo->loadMissing($categories[1], ['posts']);
        $repo->loadMissing($categories[1], ['posts']);
        self::assertSame(1, $this->manager->reads - $reads, 'After clear, recheck the empty pivot only once');
    }

    public function testLoadMissingTracksObjectsRatherThanRowIds(): void
    {
        $repo = new RlPostRepo($this->manager);
        $loaded = $repo->with(['tags'])->findOrFail(1);
        $detached = $this->hydrator->hydrate(RlPost::class, ['id' => 1, 'city_id' => 1]);
        $loaded->tags = [];
        $reads = $this->manager->reads;

        $repo->loadMissing([$loaded, $detached], ['tags']);

        self::assertSame(1, $this->manager->reads - $reads);
        self::assertSame([], $loaded->tags);
        self::assertCount(2, $detached->tags);
    }

    public function testLoadMissingCanRetryAfterAQueryFails(): void
    {
        $repo = new RlPostRepo($this->manager);
        $post = $repo->findOrFail(1);
        $this->pdo->exec('ALTER TABLE rl_tags RENAME TO temporarily_missing_tags');

        try {
            $repo->loadMissing($post, ['tags']);
            self::fail('Expected the missing relation table to fail the lookup');
        } catch (\PDOException) {
            self::assertSame([], $post->tags);
        }

        $this->pdo->exec('ALTER TABLE temporarily_missing_tags RENAME TO rl_tags');
        $repo->loadMissing($post, ['tags']);
        self::assertCount(2, $post->tags);
    }

    public function testLoadMissingWithEmptyInputOrNullForeignKeyDoesNotQuery(): void
    {
        $repo = new RlPostRepo($this->manager);
        $this->pdo->exec("INSERT INTO rl_posts (id, title) VALUES (4, 'Orphan')");
        $post = $repo->findOrFail(4);
        $reads = $this->manager->reads;

        self::assertSame([], $repo->loadMissing([], ['city']));
        self::assertSame($post, $repo->loadMissing($post, []));
        self::assertSame($post, $repo->loadMissing($post, ['city.country']));
        self::assertFalse((new \ReflectionProperty(RlPost::class, 'city'))->isInitialized($post));
        self::assertSame($reads, $this->manager->reads);
    }

    // ── 1. Raw hydration – branch B: no companion _id ─────────────────────────

    /**
     * Branch B: RlCity.$country is strictly typed (no $country_id companion).
     * The hydrator must set $country to an id-only stub so the FK is readable.
     */
    public function testHydrateManyToOneStrictlyTypedNoCompanion(): void
    {
        $city = $this->hydrator->hydrate(RlCity::class, [
            'id' => 1, 'name' => 'Paris', 'country_id' => 1,
        ]);

        self::assertInstanceOf(RlCity::class, $city);
        self::assertSame(1, $city->id);

        // The relation property must be initialized (not left uninitialized)
        $ref = new \ReflectionProperty(RlCity::class, 'country');
        self::assertTrue($ref->isInitialized($city), '$country must be initialized after hydration');

        $country = $city->country;
        self::assertInstanceOf(RlCountry::class, $country);
        self::assertSame(1, $country->id, 'Stub id must match FK');
    }

    /**
     * Branch B null FK: relation property must remain uninitialized.
     */
    public function testHydrateManyToOneNullFkLeavesPropertyUninitialized(): void
    {
        $city = $this->hydrator->hydrate(RlCity::class, [
            'id' => 1, 'name' => 'Paris', 'country_id' => null,
        ]);

        $ref = new \ReflectionProperty(RlCity::class, 'country');
        self::assertFalse($ref->isInitialized($city));
    }

    // ── 2. Raw hydration – branch A: companion _id exists ─────────────────────

    /**
     * Branch A (the issue.md scenario): RlPost.$city is strictly typed AND
     * RlPost.$city_id is the companion scalar.
     *
     * Before the fix: $city was left uninitialized, loadBelongsTo could not
     * collect the FK, ->with('city') was a silent no-op.
     *
     * After the fix: $city_id is set AND $city is a stub with id=FK.
     */
    public function testHydrateManyToOneWithCompanionIdSetsRelationPropToo(): void
    {
        $post = $this->hydrator->hydrate(RlPost::class, [
            'id' => 1, 'title' => 'Post 1', 'city_id' => 1,
        ]);

        // Companion scalar must be set
        self::assertSame(1, $post->city_id);

        // Relation property must ALSO be initialized (the bug: it was not)
        $ref = new \ReflectionProperty(RlPost::class, 'city');
        self::assertTrue(
            $ref->isInitialized($post),
            '$city must be initialized even when companion $city_id exists'
        );

        $city = $post->city;
        self::assertInstanceOf(RlCity::class, $city);
        self::assertSame(1, $city->id);
    }

    /**
     * Branch A null FK: companion _id = null, relation property stays uninitialized.
     */
    public function testHydrateManyToOneCompanionNullFkLeavesRelationUninitialized(): void
    {
        $post = $this->hydrator->hydrate(RlPost::class, [
            'id' => 1, 'title' => 'Post 1', 'city_id' => null,
        ]);

        self::assertNull($post->city_id);

        $ref = new \ReflectionProperty(RlPost::class, 'city');
        self::assertFalse($ref->isInitialized($post));
    }

    // ── 3. Union-typed relation prop ──────────────────────────────────────────

    /**
     * RlTag.$post is typed Post|int — the int FK itself should be stored directly.
     */
    public function testHydrateManyToOneUnionTypeStoresIntDirectly(): void
    {
        $tag = $this->hydrator->hydrate(RlTag::class, [
            'id' => 1, 'label' => 'php', 'post_id' => 2,
        ]);

        $post = $tag->post;
        self::assertSame(2, $post, 'Union-typed prop should hold the raw int FK before eager-load');
    }

    // ── 4. ManyToOne eager-load – branch B (no companion) ────────────────────

    /**
     * ->with('country') on RlCity must fully populate $country (not leave it as a stub).
     */
    public function testEagerLoadManyToOneNoCompanionFullyPopulatesRelation(): void
    {
        $repo = new RlCityRepo($this->manager);
        /** @var list<RlCity> $cities */
        $cities = $repo->with(['country'])->findAll();

        self::assertCount(2, $cities);

        foreach ($cities as $city) {
            $ref = new \ReflectionProperty(RlCity::class, 'country');
            self::assertTrue($ref->isInitialized($city), "\$country must be initialized on {$city->name}");

            $country = $city->country;
            self::assertInstanceOf(RlCountry::class, $country);
            self::assertNotEmpty($country->name, 'Full country name must be loaded, not just id');
        }

        self::assertSame('France',  $cities[0]->country->name);
        self::assertSame('Germany', $cities[1]->country->name);
    }

    /**
     * The issue.md exact scenario: companion _id exists, ->with() must still work.
     */
    public function testEagerLoadManyToOneWithCompanionIdFullyPopulatesRelation(): void
    {
        $repo = new RlPostRepo($this->manager);
        /** @var list<RlPost> $posts */
        $posts = $repo->with(['city'])->findAll();

        self::assertCount(3, $posts);

        foreach ($posts as $post) {
            $ref = new \ReflectionProperty(RlPost::class, 'city');
            self::assertTrue(
                $ref->isInitialized($post),
                "Post '{$post->title}': \$city must be fully initialized after ->with('city')"
            );

            $city = $post->city;
            self::assertInstanceOf(RlCity::class, $city);
            self::assertNotEmpty($city->name, "Full city name must be loaded for post '{$post->title}'");
        }

        // Spot-check correct assignment
        $byId = [];
        foreach ($posts as $p) {
            $byId[$p->id] = $p;
        }
        self::assertSame('Paris',  $byId[1]->city->name);
        self::assertSame('Paris',  $byId[2]->city->name);
        self::assertSame('Berlin', $byId[3]->city->name);
    }

    public function testEagerLoadManyToOneIssuedInOneExtraQuery(): void
    {
        $repo = new RlCityRepo($this->manager);
        $repo->with(['country'])->findAll();

        // Expect exactly 2 queries: one for cities, one batch for countries
        self::assertSame(2, $this->manager->reads, 'ManyToOne eager-load must not N+1');
    }

    // ── 5. OneToMany eager-load ───────────────────────────────────────────────

    /**
     * ->with('tags') on RlPost must populate the $tags array on every post.
     */
    public function testEagerLoadOneToManyPopulatesCollection(): void
    {
        $repo = new RlPostRepo($this->manager);
        /** @var list<RlPost> $posts */
        $posts = $repo->with(['tags'])->findAll();

        $byId = [];
        foreach ($posts as $p) {
            $byId[$p->id] = $p;
        }

        self::assertCount(2, $byId[1]->tags, 'Post 1 should have 2 tags');
        self::assertCount(0, $byId[2]->tags, 'Post 2 should have 0 tags');
        self::assertCount(1, $byId[3]->tags, 'Post 3 should have 1 tag');

        $labels = array_map(fn(RlTag $t) => $t->label, $byId[1]->tags);
        sort($labels);
        self::assertSame(['orm', 'php'], $labels);
    }

    /**
     * Parent with no children gets an empty array, not null or uninitialized.
     */
    public function testEagerLoadOneToManyEmptyCollectionIsArray(): void
    {
        $repo = new RlPostRepo($this->manager);
        /** @var list<RlPost> $posts */
        $posts = $repo->with(['tags'])->findAll();

        $emptyPost = null;
        foreach ($posts as $p) {
            if ($p->id === 2) {
                $emptyPost = $p;
            }
        }

        self::assertNotNull($emptyPost);
        self::assertIsArray($emptyPost->tags);
        self::assertEmpty($emptyPost->tags);
    }

    // ── 6. OneToOne eager-load ────────────────────────────────────────────────

    /**
     * OneToOne: Profile has $user_id companion AND a $user relation prop.
     * ->with('user') must fully populate $user.
     */
    public function testEagerLoadOneToOneFullyPopulatesRelation(): void
    {
        $repo = new RlProfileRepo($this->manager);
        /** @var list<RlProfile> $profiles */
        $profiles = $repo->with(['user'])->findAll();

        self::assertCount(2, $profiles);

        foreach ($profiles as $profile) {
            $ref = new \ReflectionProperty(RlProfile::class, 'user');
            self::assertTrue($ref->isInitialized($profile), '$user must be initialized');

            $user = $profile->user;
            self::assertInstanceOf(RlUser::class, $user);
            self::assertNotEmpty($user->name);
        }

        $byId = [];
        foreach ($profiles as $p) {
            $byId[$p->id] = $p;
        }
        self::assertSame('Alice', $byId[1]->user->name);
        self::assertSame('Bob',   $byId[2]->user->name);
    }

    // ── 7. Nested eager-load (dot-notation) ──────────────────────────────────

    /**
     * ->with('city.country'): loads city on posts, then country on each city.
     */
    public function testEagerLoadNestedRelations(): void
    {
        $repo = new RlPostRepo($this->manager);
        /** @var list<RlPost> $posts */
        $posts = $repo->with(['city.country'])->findAll();

        foreach ($posts as $post) {
            self::assertInstanceOf(RlCity::class, $post->city);
            self::assertNotEmpty($post->city->name);

            $countryRef = new \ReflectionProperty(RlCity::class, 'country');
            self::assertTrue(
                $countryRef->isInitialized($post->city),
                "Country must be loaded for city '{$post->city->name}'"
            );
            self::assertNotEmpty($post->city->country->name);
        }

        $byId = [];
        foreach ($posts as $p) {
            $byId[$p->id] = $p;
        }
        self::assertSame('France',  $byId[1]->city->country->name);
        self::assertSame('Germany', $byId[3]->city->country->name);
    }

    // ── 8. Identity map deduplication ────────────────────────────────────────

    /**
     * Two posts in the same city must share the exact same RlCity object (===).
     */
    public function testEagerLoadSharesIdentityMapInstances(): void
    {
        $repo = new RlPostRepo($this->manager);
        /** @var list<RlPost> $posts */
        $posts = $repo->with(['city'])->findAll();

        $paris = [];
        foreach ($posts as $p) {
            if ($p->city->id === 1) {
                $paris[] = $p->city;
            }
        }

        self::assertCount(2, $paris, 'Two posts share Paris');
        self::assertSame($paris[0], $paris[1], 'Same object identity via IdentityMap');
    }

    // ── 9. Without eager-load: relation is id-only stub / int ────────────────

    /**
     * Without ->with(), $city must be either:
     *   - an id-only stub (RlCity with only $id set), or
     *   - an int (for union-typed props).
     * It must NOT be a fully hydrated entity (that would require an extra query per entity).
     */
    public function testWithoutEagerLoadRelationIsStubOrInt(): void
    {
        $repo = new RlPostRepo($this->manager);
        /** @var list<RlPost> $posts */
        $posts = $repo->findAll();

        foreach ($posts as $post) {
            $ref = new \ReflectionProperty(RlPost::class, 'city');
            self::assertTrue($ref->isInitialized($post));

            $city = $post->city;
            self::assertInstanceOf(RlCity::class, $city);

            // id must be the FK value
            self::assertSame($post->city_id, $city->id);

            // Full fields must NOT be loaded (name is uninitialized on a stub)
            $nameRef = new \ReflectionProperty(RlCity::class, 'name');
            self::assertFalse(
                $nameRef->isInitialized($city),
                "Stub city must not have \$name set without eager-load"
            );
        }
        self::assertSame(1, $this->manager->reads, 'Reading relation properties does not query');
    }

    // ── 10. Multiple relations in one ->with() call ───────────────────────────

    /**
     * ->with('city', 'tags') loads both in the same repository call.
     */
    public function testEagerLoadMultipleRelationsAtOnce(): void
    {
        $repo = new RlPostRepo($this->manager);
        /** @var list<RlPost> $posts */
        $posts = $repo->with(['city', 'tags'])->findAll();

        $byId = [];
        foreach ($posts as $p) {
            $byId[$p->id] = $p;
        }

        // city fully loaded
        self::assertSame('Paris',  $byId[1]->city->name);
        self::assertSame('Berlin', $byId[3]->city->name);

        // tags loaded
        self::assertCount(2, $byId[1]->tags);
        self::assertCount(1, $byId[3]->tags);
    }

    // ── 11. Dehydrate with companion _id set (regression guard) ──────────────

    /**
     * After eager-loading, dehydrate() must still produce the correct city_id value.
     */
    public function testDehydrateAfterEagerLoadPreservesCompanionId(): void
    {
        $repo = new RlPostRepo($this->manager);
        /** @var list<RlPost> $posts */
        $posts = $repo->with(['city'])->findAll();

        $byId = [];
        foreach ($posts as $p) {
            $byId[$p->id] = $p;
        }

        $data = $this->hydrator->dehydrate($byId[1]);
        self::assertArrayHasKey('city_id', $data);
        self::assertSame(1, $data['city_id']);
    }

    /**
     * Dehydrate without eager-load: stub is present, city_id companion must survive.
     */
    public function testDehydrateWithStubPreservesCompanionId(): void
    {
        $repo = new RlPostRepo($this->manager);
        /** @var list<RlPost> $posts */
        $posts = $repo->findAll();

        $byId = [];
        foreach ($posts as $p) {
            $byId[$p->id] = $p;
        }

        $data = $this->hydrator->dehydrate($byId[3]);
        self::assertArrayHasKey('city_id', $data);
        self::assertSame(2, $data['city_id']);
    }

    // ── 12. Null FK does not break the repository ────────────────────────────

    /**
     * A post with city_id = NULL: ->with('city') must not throw and city stays uninitialized.
     */
    public function testEagerLoadWithNullFkDoesNotThrow(): void
    {
        $this->pdo->exec("INSERT INTO rl_posts (title, city_id) VALUES ('Orphan', NULL)");

        $repo = new RlPostRepo($this->manager);
        /** @var list<RlPost> $posts */
        $posts = $repo->with(['city'])->findAll();

        $orphan = null;
        foreach ($posts as $p) {
            if ($p->title === 'Orphan') {
                $orphan = $p;
            }
        }

        self::assertNotNull($orphan);
        $ref = new \ReflectionProperty(RlPost::class, 'city');
        self::assertFalse($ref->isInitialized($orphan), 'NULL FK: city must stay uninitialized');
    }

    // ── 13. Single-entity finders eager load (Bug 1) ─────────────────────────

    public function testSingleEntityFindersTriggerEagerLoading(): void
    {
        $repo = new RlPostRepo($this->manager);

        // Test find()
        $post = $repo->with(['city'])->find(1);
        self::assertNotNull($post);
        self::assertTrue((new \ReflectionProperty(RlPost::class, 'city'))->isInitialized($post));
        self::assertSame('Paris', $post->city->name);

        // Test findOneBy()
        $post2 = $repo->with(['city'])->findOneBy(['id' => 3]);
        self::assertNotNull($post2);
        self::assertTrue((new \ReflectionProperty(RlPost::class, 'city'))->isInitialized($post2));
        self::assertSame('Berlin', $post2->city->name);

        // Test findByIds()
        $posts = $repo->with(['city'])->findByIds([1, 3]);
        self::assertCount(2, $posts);
        foreach ($posts as $p) {
            self::assertTrue((new \ReflectionProperty(RlPost::class, 'city'))->isInitialized($p));
            self::assertNotEmpty($p->city->name);
        }
    }

    // ── 14. Inverse OneToOne eager loading (Bug 2) ───────────────────────────

    public function testEagerLoadInverseOneToOneFullyPopulatesRelation(): void
    {
        $repo = new RlUserRepo($this->manager);

        /** @var list<RlUser> $users */
        $users = $repo->with(['profile'])->findAll();

        self::assertCount(2, $users);

        $byId = [];
        foreach ($users as $u) {
            $byId[$u->id] = $u;
        }

        self::assertNotNull($byId[1]->profile);
        self::assertSame('Alice bio', $byId[1]->profile->bio);

        self::assertNotNull($byId[2]->profile);
        self::assertSame('Bob bio', $byId[2]->profile->bio);
    }

    // ── 15. Eager loading applies global scopes (Bug 3) ──────────────────────

    public function testEagerLoadingAppliesGlobalScopes(): void
    {
        $postRepo = new RlScopedPostRepo($this->manager);
        // Instantiate target repo to register it in registry
        $authorRepo = new RlScopedAuthorRepo($this->manager);

        /** @var list<RlScopedPost> $posts */
        $posts = $postRepo->with(['author'])->findAll();

        self::assertCount(2, $posts);

        // Post 1's author is active
        self::assertInstanceOf(RlScopedAuthor::class, $posts[0]->author);
        self::assertSame('Active Author', $posts[0]->author->name);

        // Post 2's author is soft-deleted, so it should NOT be loaded
        $author = $posts[1]->author;
        if ($author instanceof RlScopedAuthor) {
            self::assertFalse(
                (new \ReflectionProperty(RlScopedAuthor::class, 'name'))->isInitialized($author)
            );
        } else {
            self::assertNotInstanceOf(RlScopedAuthor::class, $author);
        }
    }
}
