/**
 * Copyright 2026 LinkedIn Corporation. All rights reserved.
 * Licensed under the BSD-2 Clause license.
 * See LICENSE in the project root for license information.
 */
package com.linkedin.coral.trino.rel2trino;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import org.apache.avro.Schema;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql2rel.SqlToRelConverter;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.types.Types;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import com.linkedin.coral.common.catalog.CoralCatalog;
import com.linkedin.coral.common.catalog.CoralTable;
import com.linkedin.coral.common.catalog.IcebergTable;
import com.linkedin.coral.common.catalog.OpenHouseView;
import com.linkedin.coral.common.types.StructType;
import com.linkedin.coral.hive.hive2rel.HiveToRelConverter;
import com.linkedin.coral.schema.avro.RelToAvroSchemaConverter;
import com.linkedin.coral.schema.avro.ViewToAvroSchemaConverter;
import com.linkedin.coral.trino.trino2rel.parsetree.TrinoParserDriver;

import static com.linkedin.coral.trino.rel2trino.OpenHouseViewFixtures.*;
import static org.testng.Assert.*;


/**
 * Resolving OpenHouse (OH) Spark-authored native views ({@link OpenHouseView}) supplied by an ordinary
 * {@link com.linkedin.coral.common.catalog.CoralCatalog} through Coral's existing Hive/Spark-to-Rel, Rel-to-Trino and
 * Rel-to-Avro pipeline. Every case uses public seams only: {@link HiveToRelConverter#convertView},
 * {@link HiveToRelConverter#convertSql}, {@link RelToTrinoConverter#convert},
 * {@link com.linkedin.coral.schema.avro.RelToAvroSchemaConverter#convert} and
 * {@link ViewToAvroSchemaConverter#toAvroSchema(String, String)}; emitted Trino SQL is parsed, not string-matched.
 */
public class OpenHouseViewIntegrationTest {

  private FixtureCatalog provider;

  @BeforeMethod
  public void setUp() {
    provider = standardProvider();
  }

  private static Schema optional(Schema.Type type) {
    return Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(type));
  }

  private static Set<String> origins(String... columns) {
    return new TreeSet<>(Arrays.asList(columns));
  }

  // ---------------------------------------------------------------------------------------------
  // Root and nested native views over qualified persistent relations
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testQualifiedNestedViewsResolveToBaseTables() throws Exception {
    Resolution resolution = resolve(provider, "reports", "root");

    // Plan: only the real physical inputs, no views and no decoys from the owner's or the default database.
    assertEquals(scannedTables(resolution.rel), Arrays.asList("lookup.labels", "tracking.events"));
    assertEquals(resolution.rel.getRowType().getFieldNames(), Arrays.asList("id", "tag", "label_name"));
    assertEquals(outputOrigins(resolution.rel), Arrays.asList(origins("tracking.events.id"),
        origins("tracking.events.id", "tracking.events.label"), origins("lookup.labels.name")));
    assertEquals(joins(resolution.rel),
        Collections.singletonList("LEFT [lookup.labels.label_id] = [tracking.events.id]"));
    assertEquals(filterConjuncts(resolution.rel),
        Arrays.asList("[tracking.events.id] > 10", "[tracking.events.region] = us"));

    // Trino: exact two-part physical names only, the left join, and the published output names.
    assertEquals(trinoTableNames(resolution.trino), Arrays.asList("lookup.labels", "tracking.events"),
        resolution.trinoSql);
    assertEquals(trinoJoin(resolution.trino),
        "LEFT [tracking.events] [lookup.labels] ON lookup.labels.label_id = tracking.events.id", resolution.trinoSql);
    assertEquals(topLevelOutputNames(resolution.trino), Arrays.asList("id", "tag", "label_name"), resolution.trinoSql);
    // Existing functions without per-view registration: nvl lowers to coalesce, and concat keeps the existing cast of
    // its numeric operand to varchar.
    Set<String> functions = trinoFunctionNames(resolution.trino);
    assertTrue(functions.contains("coalesce") && !functions.contains("nvl"), functions + "\n" + resolution.trinoSql);
    assertEquals(trinoConcatCalls(resolution.trino), Collections.singletonList("concat(label, cast(id as varchar))"),
        resolution.trinoSql);
  }

  @Test
  public void testAvroFromExpandedPlanMatchesNamedViewSchema() throws Exception {
    Resolution resolution = resolve(provider, "reports", "root");
    Schema named = ViewToAvroSchemaConverter.create(provider).toAvroSchema("reports", "root");

    // Each field is exactly an optional (null-first) union of its type: not required, no extra branches.
    Map<String, Schema> expected = new LinkedHashMap<>();
    expected.put("id", optional(Schema.Type.LONG));
    expected.put("tag", optional(Schema.Type.STRING));
    expected.put("label_name", optional(Schema.Type.STRING));
    assertEquals(avroFieldSchemas(resolution.avro), expected);
    assertSameAvroFieldLists(resolution.avro, named);
  }

  // ---------------------------------------------------------------------------------------------
  // Published column names and supported dialect
  // ---------------------------------------------------------------------------------------------

  /**
   * The stored (DDL alias) names are published by position over the computed outputs, at the root and when a named
   * parent reads the child by those stored names; the plan, Trino and same-plan Avro agree. A query whose visible
   * output count differs from the stored schema fails with the ordinary arity error naming the view and both counts.
   */
  @Test
  public void testNonStarViewPublishesStoredNamesByPosition() throws Exception {
    // Mixed-case stored names differ from the Spark label and Calcite's generated alias of upper(label).
    provider
        .put("reports", "renamed",
            sparkView("reports", "renamed", "SELECT id, upper(label) FROM tracking.events",
                struct(bigintField("userId"), stringField("Label_Upper"))).build())
        .put("reports", "renamed_parent",
            sparkView("reports", "renamed_parent", "SELECT Label_Upper, userId FROM reports.renamed",
                struct(stringField("Label_Upper"), bigintField("userId"))).build())
        .put("reports", "too_wide",
            sparkView("reports", "too_wide", "SELECT id, label FROM tracking.events", struct(bigintField("id")))
                .build());

    Resolution renamed = resolve(provider, "reports", "renamed");
    assertEquals(renamed.rel.getRowType().getFieldNames(), Arrays.asList("userId", "Label_Upper"));
    assertEquals(relTypes(renamed.rel), Arrays.asList(SqlTypeName.BIGINT, SqlTypeName.VARCHAR));
    assertEquals(outputOrigins(renamed.rel),
        Arrays.asList(origins("tracking.events.id"), origins("tracking.events.label")));
    assertEquals(topLevelOutputNames(renamed.trino), Arrays.asList("userId", "Label_Upper"), renamed.trinoSql);
    assertEquals(avroFieldNames(renamed.avro), Arrays.asList("userId", "Label_Upper"));
    assertSameAvroFieldLists(renamed.avro,
        ViewToAvroSchemaConverter.create(provider).toAvroSchema("reports", "renamed"));

    Resolution parent = resolve(provider, "reports", "renamed_parent");
    assertEquals(parent.rel.getRowType().getFieldNames(), Arrays.asList("Label_Upper", "userId"));
    assertEquals(relTypes(parent.rel), Arrays.asList(SqlTypeName.VARCHAR, SqlTypeName.BIGINT));
    assertEquals(outputOrigins(parent.rel),
        Arrays.asList(origins("tracking.events.label"), origins("tracking.events.id")));
    assertEquals(topLevelOutputNames(parent.trino), Arrays.asList("Label_Upper", "userId"), parent.trinoSql);
    assertEquals(avroFieldNames(parent.avro), Arrays.asList("Label_Upper", "userId"));
    assertSameAvroFieldLists(parent.avro,
        ViewToAvroSchemaConverter.create(provider).toAvroSchema("reports", "renamed_parent"));

    RuntimeException arity =
        expectThrows(RuntimeException.class, () -> new HiveToRelConverter(provider).convertView("reports", "too_wide"));
    assertArityReason(arity, "reports.too_wide", 2, 1);
  }

  /**
   * An aggregate root (no top-level projection to rename) still publishes its stored names: the computed
   * {@code count(*)} is published as {@code event_count} with its actual BIGINT type in the plan, in the emitted
   * Trino SQL and in the same-plan and named Avro.
   */
  @Test
  public void testAggregateRootPublishesStoredNames() throws Exception {
    provider.put("reports", "region_counts",
        sparkView("reports", "region_counts", "SELECT region, count(*) FROM tracking.events GROUP BY region",
            struct(stringField("region"), bigintField("event_count"))).build());

    Resolution resolution = resolve(provider, "reports", "region_counts");
    assertEquals(resolution.rel.getRowType().getFieldNames(), Arrays.asList("region", "event_count"));
    assertEquals(relTypes(resolution.rel), Arrays.asList(SqlTypeName.VARCHAR, SqlTypeName.BIGINT));
    assertEquals(topLevelOutputNames(resolution.trino), Arrays.asList("region", "event_count"), resolution.trinoSql);
    Map<String, Schema> expected = new LinkedHashMap<>();
    expected.put("region", optional(Schema.Type.STRING));
    expected.put("event_count", optional(Schema.Type.LONG));
    assertEquals(avroFieldSchemas(resolution.avro), expected);
    assertSameAvroFieldLists(resolution.avro,
        ViewToAvroSchemaConverter.create(provider).toAvroSchema("reports", "region_counts"));
  }

  /**
   * A view whose visible output is already a projection with an authored alias publishes its stored name everywhere:
   * the authored label {@code authored-label} (not a valid Avro name) never reaches the plan, the Trino SQL or the
   * same-plan and named Avro, which carry {@code published_id} with its actual type.
   */
  @Test
  public void testProjectedAuthoredAliasPublishesStoredName() throws Exception {
    provider.put("reports", "relabelled", sparkView("reports", "relabelled",
        "SELECT id AS `authored-label` FROM tracking.events", struct(bigintField("published_id"))).build());

    RelNode rel = new HiveToRelConverter(provider).convertView("reports", "relabelled");
    assertEquals(rel.getRowType().getFieldNames(), Collections.singletonList("published_id"));
    assertEquals(relTypes(rel), Collections.singletonList(SqlTypeName.BIGINT));
    assertEquals(scannedTables(rel), Collections.singletonList("tracking.events"));
    String trinoSql = new RelToTrinoConverter(provider).convert(rel);
    assertEquals(topLevelOutputNames(TrinoParserDriver.parse(trinoSql)), Collections.singletonList("published_id"),
        trinoSql);

    Schema sameplan = new RelToAvroSchemaConverter(provider).convert(rel, false, false);
    Map<String, Schema> expected = new LinkedHashMap<>();
    expected.put("published_id", optional(Schema.Type.LONG));
    assertEquals(avroFieldSchemas(sameplan), expected);
    assertSameAvroFieldLists(sameplan,
        ViewToAvroSchemaConverter.create(provider).toAvroSchema("reports", "relabelled"));
  }

  /**
   * Legacy-only conversion keeps working with a converter subclass that supplies an ordinary Calcite catalog reader
   * through the existing protected override: an ordinary query over a legacy Hive view resolves the view's unqualified
   * name in {@code default}, as before. (Native views are not required to work with such readers.)
   */
  @Test
  public void testLegacyHiveViewWorksWithCustomCatalogReader() throws Exception {
    provider.put("legacy", "hv", hiveView("legacy", "hv", "SELECT id FROM events", "id"));
    HiveToRelConverter converter = new HiveToRelConverter(provider) {
      private CalciteCatalogReader plain;

      @Override
      protected CalciteCatalogReader getCalciteCatalogReader() {
        if (plain == null) {
          CalciteCatalogReader stock = super.getCalciteCatalogReader();
          plain = new CalciteCatalogReader(stock.getRootSchema(), stock.nameMatcher(), stock.getSchemaPaths(),
              stock.getTypeFactory(), stock.getConfig()) {
          };
        }
        return plain;
      }
    };

    RelNode rel = converter.convertSql("SELECT id FROM legacy.hv");
    assertEquals(scannedTables(rel), Collections.singletonList("default.events"));
    assertEquals(rel.getRowType().getFieldNames(), Collections.singletonList("id"));
  }

  /**
   * Native expansion uses the converter's normal catalog-reader paths: a native parent, the native child it reads and
   * their qualified relations are all looked up under {@code [[hive, default], [hive], []]}, the same paths ordinary
   * SQL uses before and after, whatever the recorded default database of either view. The schema paths the
   * converter's own catalog reader reports at each real catalog lookup show this; the lookup of the named root itself
   * is not asserted.
   */
  @Test
  public void testNativeExpansionUsesTheConvertersOwnSchemaPaths() throws Exception {
    provider.put("reports", "after_child",
        sparkView("reports", "after_child",
            "SELECT c.id, c.label_name, e.region FROM reports.child c JOIN reports.events e ON c.id = e.id",
            struct(bigintField("id"), stringField("label_name"), stringField("region"))).build());
    Map<String, Set<List<List<String>>>> lookupPaths = new HashMap<>();
    PathRecordingCatalog catalog = new PathRecordingCatalog(provider, lookupPaths);
    ReaderExposingConverter converter = new ReaderExposingConverter(catalog);
    catalog.reader = converter.reader();
    Set<List<List<String>>> ownPaths = Collections.singleton(Arrays.asList(Arrays.asList("hive", "default"),
        Collections.singletonList("hive"), Collections.<String> emptyList()));

    assertOrdinarySqlUsesOwnPaths(converter, lookupPaths, ownPaths);
    lookupPaths.clear();
    RelNode parent = converter.convertView("reports", "after_child");
    assertEquals(scannedTables(parent), Arrays.asList("lookup.labels", "reports.events", "tracking.events"));
    for (String relation : Arrays.asList("reports.child", "reports.events", "tracking.events", "lookup.labels")) {
      assertEquals(lookupPaths.get(relation), ownPaths, relation + " in " + lookupPaths);
    }
    assertOrdinarySqlUsesOwnPaths(converter, lookupPaths, ownPaths);
  }

  private static void assertOrdinarySqlUsesOwnPaths(HiveToRelConverter converter,
      Map<String, Set<List<List<String>>>> lookupPaths, Set<List<List<String>>> ownPaths) {
    lookupPaths.clear();
    assertEquals(scannedTables(converter.convertSql("SELECT id FROM events")),
        Collections.singletonList("default.events"));
    assertEquals(lookupPaths.get("default.events"), ownPaths, lookupPaths.toString());
  }

  /** Exposes the converter's own cached catalog reader, the one its validator resolves names with. */
  private static final class ReaderExposingConverter extends HiveToRelConverter {
    ReaderExposingConverter(CoralCatalog catalog) {
      super(catalog);
    }

    CalciteCatalogReader reader() {
      return getCalciteCatalogReader();
    }
  }

  /** Delegates to a catalog, recording the reader's schema paths at each table lookup once a reader is attached. */
  private static final class PathRecordingCatalog implements CoralCatalog {
    private final CoralCatalog delegate;
    private final Map<String, Set<List<List<String>>>> lookupPaths;
    private CalciteCatalogReader reader;

    PathRecordingCatalog(CoralCatalog delegate, Map<String, Set<List<List<String>>>> lookupPaths) {
      this.delegate = delegate;
      this.lookupPaths = lookupPaths;
    }

    @Override
    public CoralTable getTable(String namespace, String tableName) {
      if (reader != null) {
        lookupPaths.computeIfAbsent(namespace + "." + tableName, k -> new LinkedHashSet<>())
            .add(reader.getSchemaPaths());
      }
      return delegate.getTable(namespace, tableName);
    }

    @Override
    public boolean namespaceExists(String namespace) {
      return delegate.namespaceExists(namespace);
    }

    @Override
    public List<String> getAllTables(String namespace) {
      return delegate.getAllTables(namespace);
    }

    @Override
    public List<String> getAllNamespaces() {
      return delegate.getAllNamespaces();
    }
  }

  /** A named root, native or legacy, is looked up in the catalog once. */
  @Test
  public void testNamedViewIsLookedUpOnce() throws Exception {
    provider.put("legacy", "hv", hiveView("legacy", "hv", "SELECT id FROM events", "id"));
    Map<String, Integer> lookups = new HashMap<>();
    CoralCatalog counting = new CoralCatalog() {
      @Override
      public CoralTable getTable(String namespace, String tableName) {
        lookups.merge(namespace + "." + tableName, 1, Integer::sum);
        return provider.getTable(namespace, tableName);
      }

      @Override
      public boolean namespaceExists(String namespace) {
        return provider.namespaceExists(namespace);
      }

      @Override
      public List<String> getAllTables(String namespace) {
        return provider.getAllTables(namespace);
      }

      @Override
      public List<String> getAllNamespaces() {
        return provider.getAllNamespaces();
      }
    };
    HiveToRelConverter converter = new HiveToRelConverter(counting);

    converter.convertView("reports", "child");
    converter.convertView("legacy", "hv");
    assertEquals(lookups.get("reports.child"), Integer.valueOf(1), lookups.toString());
    assertEquals(lookups.get("legacy.hv"), Integer.valueOf(1), lookups.toString());
  }

  @Test
  public void testMissingNamedViewFailsWithNotFound() {
    RuntimeException failure =
        expectThrows(RuntimeException.class, () -> new HiveToRelConverter(provider).convertView("reports", "absent"));
    assertEquals(failure.getMessage(), "Table/view not found: reports.absent");
  }

  /**
   * One message names the view and ties the visible count to the query output and the stored count to the stored
   * schema.
   */
  private static void assertArityReason(Throwable failure, String view, int visible, int stored) {
    String storedRole = "(?:\\bstored\\s+(?:schema|columns?|fields?)\\D{0,20}?\\b" + stored + "\\b|\\b" + stored
        + "\\s+stored\\s+(?:columns?|fields?)\\b)";
    String visibleRole = "(?:\\b(?:outputs?|has|produces?|returns?)\\D{0,12}?\\b" + visible
        + "\\s+(?:visible\\s+|output\\s+|query\\s+)?(?:columns?|fields?)\\b|\\b(?:visible|output)\\s+"
        + "(?:width|arity|count|columns?)\\D{0,12}?\\b" + visible + "\\b)";
    String quotedView = java.util.regex.Pattern.quote(view);
    assertTrue(
        anyMessageMatches(failure, "(?is)^(?=.*" + quotedView + ")(?=.*" + storedRole + ")(?=.*" + visibleRole + ")"),
        "Expected the arity reason (" + visible + " visible, " + stored + " stored):\n" + chainMessages(failure));
  }

  /** Only Spark-authored SQL is parsed; another recorded dialect fails with an unsupported-dialect reason. */
  @Test
  public void testNonSparkDialectFailsClearly() throws Exception {
    provider.put("reports", "other_dialect",
        OpenHouseView.builder("reports", "other_dialect").sql("SELECT id FROM tracking.events").dialect("trino")
            .schema(struct(bigintField("id"))).defaultNamespace(Collections.singletonList("reports")).build());

    RuntimeException failure = expectThrows(RuntimeException.class,
        () -> new HiveToRelConverter(provider).convertView("reports", "other_dialect"));
    assertTrue(
        anyMessageMatches(failure,
            "(?is)^(?=.*reports\\.other_dialect)(?=.*\\btrino\\b)(?=.*\\bdialect\\b)"
                + "(?=.*\\b(?:unsupported|not supported|only|cannot)\\b)"),
        "Expected an unsupported-dialect reason naming the view and dialect:\n" + chainMessages(failure));
  }

  // ---------------------------------------------------------------------------------------------
  // One-part names: visible CTEs, then Coral's normal default database
  // ---------------------------------------------------------------------------------------------

  /** The missing-object failure for {@code relation}, as thrown or as a cause of a nested expansion's failure. */
  private static void assertRelationNotFound(Throwable failure, String relation) {
    assertFailureCauseContains(failure, "Object '" + relation + "' not found");
  }

  /** The failure when the catalog has no {@code default} namespace, wherever the validator reports it. */
  private static void assertNoDefaultNamespace(Throwable failure) {
    assertFailureCauseContains(failure, "Object 'default' not found within 'hive'");
  }

  private static void assertFailureCauseContains(Throwable failure, String expected) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause.getMessage() != null && cause.getMessage().contains(expected)) {
        return;
      }
    }
    fail("Expected a failure containing \"" + expected + "\":\n" + chainMessages(failure));
  }

  /** {@code tracking.tagged(id bigint, tags array<string>)}. */
  private void putTaggedTable() {
    provider.put("tracking", "tagged",
        icebergTable("tracking", "tagged",
            new org.apache.iceberg.Schema(Types.NestedField.optional(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "tags", Types.ListType.ofOptional(3, Types.StringType.get())))));
  }

  /**
   * A LATERAL VIEW over a qualified table: the exploded {@code tags} is a one-part column expression, not a relation.
   */
  @Test
  public void testLateralViewOverQualifiedTableAcceptsColumnExpression() throws Exception {
    putTaggedTable();
    provider.put("reports", "exploded",
        sparkView("reports", "exploded", "SELECT id, tag FROM tracking.tagged LATERAL VIEW EXPLODE(tags) x AS tag",
            struct(bigintField("id"), stringField("tag"))).build());

    RelNode rel = new HiveToRelConverter(provider).convertView("reports", "exploded");
    assertEquals(scannedTables(rel), Collections.singletonList("tracking.tagged"));
    assertEquals(rel.getRowType().getFieldNames(), Arrays.asList("id", "tag"));
  }

  /**
   * One-part names that match an earlier visible CTE exactly, including its mixed case {@code Events}, bind to it in
   * later CTE items, a FROM subquery, both set-operation arms and an expression subquery, ahead of Coral's
   * {@code default} database: only the qualified {@code tracking.events} is read, never the decoys
   * {@code default.events} or {@code reports.events} (the recorded default database).
   */
  @Test
  public void testVisibleCteNamesResolveInNestedQueriesAndExpressions() throws Exception {
    provider.put("reports", "cte_scopes",
        sparkView("reports", "cte_scopes",
            "WITH Events AS (SELECT id FROM tracking.events), seen AS (SELECT id FROM Events) "
                + "SELECT d.id FROM (SELECT id FROM seen UNION ALL SELECT id FROM Events) d "
                + "WHERE d.id IN (SELECT id FROM Events) ORDER BY id",
            struct(bigintField("id"))).build());

    RelNode rel = new HiveToRelConverter(provider).convertView("reports", "cte_scopes");
    assertEquals(new TreeSet<>(scannedTables(rel)), Collections.singleton("tracking.events"));
    assertEquals(rel.getRowType().getFieldNames(), Collections.singletonList("id"));
  }

  /** The catalog as seen by a deployment with no {@code default} database: no such namespace and no tables in it. */
  private static CoralCatalog withoutDefaultDatabase(CoralCatalog catalog) {
    return new CoralCatalog() {
      @Override
      public CoralTable getTable(String namespace, String tableName) {
        return isDefault(namespace) ? null : catalog.getTable(namespace, tableName);
      }

      @Override
      public boolean namespaceExists(String namespace) {
        return !isDefault(namespace) && catalog.namespaceExists(namespace);
      }

      @Override
      public List<String> getAllTables(String namespace) {
        return isDefault(namespace) ? Collections.<String> emptyList() : catalog.getAllTables(namespace);
      }

      @Override
      public List<String> getAllNamespaces() {
        List<String> namespaces = new ArrayList<>(catalog.getAllNamespaces());
        namespaces.removeIf(this::isDefault);
        return namespaces;
      }

      private boolean isDefault(String namespace) {
        return "default".equalsIgnoreCase(namespace);
      }
    };
  }

  private static Object[] row(String description, String sql, String... defaultPresentTables) {
    return new Object[] { description, sql, Arrays.asList(defaultPresentTables) };
  }

  @DataProvider(name = "onePartRelation")
  public Object[][] onePartRelation() {
    // Description, query, and the tables read when `default` has the one-part name.
    return new Object[][] { row("plain", "SELECT id FROM events", "default.events"), row("join",
        "SELECT t.id FROM tracking.events t JOIN events e ON t.id = e.id", "default.events",
        "tracking.events"), row("from subquery", "SELECT d.id FROM (SELECT id FROM events) d", "default.events"), row(
            "union arm", "SELECT id FROM tracking.events UNION ALL SELECT id FROM events", "default.events",
            "tracking.events"), row("expression subquery",
                "SELECT id FROM tracking.events WHERE id IN (SELECT id FROM events)", "default.events",
                "tracking.events"),
        // CTE names bind by exact case, so `events` is not the CTE `Events`: it is a persistent name.
        row("case-different CTE name", "WITH Events AS (SELECT id FROM tracking.events) SELECT id FROM events",
            "default.events"),
        // A CTE item does not see itself, so its `events` is a persistent name.
        row("self reference", "WITH events AS (SELECT id FROM events) SELECT id FROM events", "default.events"),
        // A CTE item does not see a later item, so `child` is a persistent name.
        row("forward reference",
            "WITH a AS (SELECT id FROM child), child AS (SELECT id FROM tracking.events) SELECT id FROM a",
            "default.child") };
  }

  /**
   * A one-part name that is not a visible CTE resolves exactly as it does in ordinary Coral SQL on the same converter:
   * to the {@code default} database's relation of that name when it exists, even though the view records the default
   * database {@code reports} whose {@code reports.events} also exists. Without a {@code default} namespace it fails,
   * as the validator's missing {@code default} within {@code hive}. The tables read and the failure are the same for
   * the native view and for the same query as ordinary SQL.
   */
  @Test(dataProvider = "onePartRelation")
  public void testOnePartRelationResolvesLikeOrdinaryCoralSql(String description, String sql,
      List<String> defaultPresentTables) throws Exception {
    provider.put("reports", "native", OpenHouseView.builder("reports", "native").sql(sql).dialect("spark")
        .schema(struct(bigintField("id"))).defaultNamespace(Collections.singletonList("reports")).build());

    HiveToRelConverter present = new HiveToRelConverter(provider);
    assertEquals(scannedTables(present.convertView("reports", "native")), defaultPresentTables);
    assertEquals(scannedTables(present.convertSql(sql)), defaultPresentTables);

    HiveToRelConverter absent = new HiveToRelConverter(withoutDefaultDatabase(provider));
    assertNoDefaultNamespace(expectThrows(RuntimeException.class, () -> absent.convertView("reports", "native")));
    assertNoDefaultNamespace(expectThrows(RuntimeException.class, () -> absent.convertSql(sql)));
  }

  /**
   * With a {@code default} namespace that lacks the name, a one-part name fails as a missing object, for the native
   * view and ordinary SQL alike, even though the recorded default database {@code reports} has that relation.
   */
  @Test
  public void testOnePartRelationMissingFromExistingDefaultDatabaseFails() throws Exception {
    provider.put("reports", "only_in_reports", icebergTable("reports", "only_in_reports", eventsSchema()));
    provider.put("reports", "native",
        OpenHouseView.builder("reports", "native").sql("SELECT id FROM only_in_reports").dialect("spark")
            .schema(struct(bigintField("id"))).defaultNamespace(Collections.singletonList("reports")).build());

    HiveToRelConverter converter = new HiveToRelConverter(provider);
    assertRelationNotFound(expectThrows(RuntimeException.class, () -> converter.convertView("reports", "native")),
        "only_in_reports");
    assertRelationNotFound(
        expectThrows(RuntimeException.class, () -> converter.convertSql("SELECT id FROM only_in_reports")),
        "only_in_reports");
  }

  @DataProvider(name = "recordedDefaultDatabase")
  public Object[][] recordedDefaultDatabase() {
    List<String> multiLevel = Arrays.asList("reports", "sub");
    return new Object[][] { { "absent", null }, { "multi-level", multiLevel }, { "reports", Collections
        .singletonList("reports") }, { "tracking", Collections.singletonList("tracking") } };
  }

  /**
   * The view's recorded default database never overrides Coral's: with any recorded value, an unqualified
   * {@code events} reads {@code default.events}, not {@code reports.events}, {@code tracking.events} or
   * {@code sub.events}.
   */
  @Test(dataProvider = "recordedDefaultDatabase")
  public void testRecordedDefaultDatabaseDoesNotOverrideCoralDefault(String description, List<String> defaultNamespace)
      throws Exception {
    OpenHouseView.Builder view = OpenHouseView.builder("reports", "native").sql("SELECT id FROM events")
        .dialect("spark").schema(struct(bigintField("id")));
    if (defaultNamespace != null) {
      view.defaultNamespace(defaultNamespace);
    }
    provider.put("reports", "native", view.build());

    assertEquals(scannedTables(new HiveToRelConverter(provider).convertView("reports", "native")),
        Collections.singletonList("default.events"));
  }

  /**
   * Qualified references name their own database, whatever the recorded default database ({@code tracking}) and
   * Coral's {@code default}; a qualified reference to {@code default} is an ordinary one.
   */
  @Test
  public void testQualifiedReferencesIgnoreTheRecordedAndCoralDefaultDatabases() throws Exception {
    provider.put("reports", "native",
        OpenHouseView.builder("reports", "native")
            .sql("SELECT a.id FROM reports.events a JOIN default.events b ON a.id = b.id "
                + "JOIN tracking.events c ON a.id = c.id")
            .dialect("spark").schema(struct(bigintField("id"))).defaultNamespace(Collections.singletonList("tracking"))
            .build());

    assertEquals(new TreeSet<>(scannedTables(new HiveToRelConverter(provider).convertView("reports", "native"))),
        new TreeSet<>(Arrays.asList("default.events", "reports.events", "tracking.events")));
  }

  /**
   * A nested view's one-part name resolves the same way, in a child reached only through a qualified parent: the
   * forward CTE reference to {@code child} reads {@code default.child} (not the persistent view
   * {@code reports.child}) when {@code default} has it, and otherwise the parent's failure carries the missing
   * {@code default} namespace.
   */
  @Test
  public void testNestedViewOnePartNameResolvesInTheDefaultDatabase() throws Exception {
    provider.put("reports", "bad",
        sparkView("reports", "bad",
            "WITH a AS (SELECT id FROM child), child AS (SELECT id FROM tracking.events) SELECT id FROM a",
            struct(bigintField("id"))).build());
    provider.put("reports", "over_bad",
        sparkView("reports", "over_bad", "SELECT id FROM reports.bad", struct(bigintField("id"))).build());

    assertEquals(scannedTables(new HiveToRelConverter(provider).convertView("reports", "over_bad")),
        Collections.singletonList("default.child"));
    assertNoDefaultNamespace(expectThrows(RuntimeException.class,
        () -> new HiveToRelConverter(withoutDefaultDatabase(provider)).convertView("reports", "over_bad")));
  }

  /**
   * An array expression over an unqualified table: with {@code default.tagged} present it reads that table; with no
   * {@code default} table it fails during array type derivation, with the missing object only in the failure's
   * cause chain (the known type-derivation limitation, unchanged here). The same expression over
   * {@code tracking.tagged} converts, indexing to a string.
   */
  @Test
  public void testArrayIndexOverUnqualifiedTable() throws Exception {
    putTaggedTable();
    provider.put("reports", "indexed", OpenHouseView.builder("reports", "indexed")
        .sql("SELECT tags[0] AS tag FROM tracking.tagged").dialect("spark").schema(struct(stringField("tag"))).build());
    provider.put("reports", "indexed_unqualified", OpenHouseView.builder("reports", "indexed_unqualified")
        .sql("SELECT tags[0] AS tag FROM tagged").dialect("spark").schema(struct(stringField("tag"))).build());

    Resolution indexed = resolve(provider, "reports", "indexed");
    assertEquals(scannedTables(indexed.rel), Collections.singletonList("tracking.tagged"));
    assertEquals(indexed.rel.getRowType().getFieldNames(), Collections.singletonList("tag"));
    assertEquals(relTypes(indexed.rel), Collections.singletonList(SqlTypeName.VARCHAR));
    assertEquals(trinoTableNames(indexed.trino), Collections.singletonList("tracking.tagged"), indexed.trinoSql);

    assertRelationNotFound(expectThrows(RuntimeException.class,
        () -> new HiveToRelConverter(provider).convertView("reports", "indexed_unqualified")), "tagged");

    provider.put("default", "tagged",
        icebergTable("default", "tagged",
            new org.apache.iceberg.Schema(Types.NestedField.optional(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "tags", Types.ListType.ofOptional(3, Types.StringType.get())))));
    assertEquals(scannedTables(new HiveToRelConverter(provider).convertView("reports", "indexed_unqualified")),
        Collections.singletonList("default.tagged"));
  }

  // ---------------------------------------------------------------------------------------------
  // A sole direct star over one physical Iceberg table after allowed column additions
  // ---------------------------------------------------------------------------------------------

  private static Schema optional(Schema schema) {
    return Schema.createUnion(Schema.create(Schema.Type.NULL), schema);
  }

  /** Iceberg columns with field ids in order: {@code id} is a long, every other column a string. */
  private static org.apache.iceberg.Schema schemaOf(String... columns) {
    org.apache.iceberg.types.Types.NestedField[] fields =
        new org.apache.iceberg.types.Types.NestedField[columns.length];
    for (int i = 0; i < columns.length; i++) {
      fields[i] = org.apache.iceberg.types.Types.NestedField.optional(i + 1, columns[i], columns[i].equals("id")
          ? org.apache.iceberg.types.Types.LongType.get() : org.apache.iceberg.types.Types.StringType.get());
    }
    return new org.apache.iceberg.Schema(fields);
  }

  private org.apache.iceberg.Table putTable(String db, String name, org.apache.iceberg.Schema schema,
      PartitionSpec spec) {
    org.apache.iceberg.Table table = liveIcebergTable(db, name, schema, spec, Collections.emptyMap());
    provider.put(db, name, new IcebergTable(table));
    return table;
  }

  private static List<Boolean> relNullability(RelNode rel) {
    List<Boolean> nullability = new java.util.ArrayList<>();
    for (org.apache.calcite.rel.type.RelDataTypeField field : rel.getRowType().getFieldList()) {
      nullability.add(field.getType().isNullable());
    }
    return nullability;
  }

  /**
   * A sole {@code T.*} (ordinary alias, case-different qualifier, scalar filter) over the qualified
   * {@code tracking.parted}, in a view whose recorded default database is not its own, keeps its stored output after a
   * column is added just before the
   * partition-source suffix. {@code tracking.parted(id, event_time, datepartition)} is partitioned by
   * {@code bucket(datepartition, 8)}, {@code truncate(datepartition, 4)} and {@code day(event_time)}: two distinct sources
   * listed in the reverse of their schema order, with partition field names unlike the sources, and stored aliases
   * unlike either. The stored names bind to {@code id}, {@code event_time} and {@code datepartition} (never
   * {@code new_data}) with their current types; the scan stays full width and the filter stays, in the plan and in
   * the parsed Trino SQL, and the same-plan Avro matches the named Avro. The physical {@code id} is a required long
   * while its stored declaration {@code key} is an optional string: the current type is published, never the stored
   * one, i.e. BIGINT in the plan (nullable, as Coral already types every physical scan column) and a non-null long in
   * the Avro, which follows the physical field. A parent reading the child through an alias reads its published row;
   * the explicit projection is unaffected.
   */
  @Test
  public void testDirectStarKeepsStoredColumnsOverPartitionSuffixAfterAddition() throws Exception {
    org.apache.iceberg.Schema schema = new org.apache.iceberg.Schema(
        org.apache.iceberg.types.Types.NestedField.required(1, "id", org.apache.iceberg.types.Types.LongType.get()),
        org.apache.iceberg.types.Types.NestedField.optional(2, "event_time",
            org.apache.iceberg.types.Types.TimestampType.withZone()),
        org.apache.iceberg.types.Types.NestedField.optional(3, "datepartition",
            org.apache.iceberg.types.Types.StringType.get()));
    PartitionSpec spec = PartitionSpec.builderFor(schema).bucket("datepartition", 8).truncate("datepartition", 4)
        .day("event_time").build();
    List<Integer> specSources = new java.util.ArrayList<>();
    for (org.apache.iceberg.PartitionField partitionField : spec.fields()) {
      specSources.add(partitionField.sourceId());
    }
    assertEquals(specSources, Arrays.asList(3, 3, 2), "Fixture: spec sources in reverse schema order");
    org.apache.iceberg.Table parted = putTable("tracking", "parted", schema, spec);
    // The stored declaration of the required physical id is an optional string.
    StructType stored = struct(stringField("key"), timestampField("day"), stringField("dp"));
    provider.put("reports", "parted_star",
        OpenHouseView.builder("reports", "parted_star").sql("SELECT T.* FROM tracking.parted t WHERE t.id > 0")
            .dialect("spark").schema(stored).defaultNamespace(Collections.singletonList("tracking")).build());
    provider.put("reports", "parted_explicit",
        sparkView("reports", "parted_explicit", "SELECT id, event_time, datepartition FROM tracking.parted", stored)
            .build());
    provider.put("reports", "parted_parent", sparkView("reports", "parted_parent",
        "SELECT c.dp, c.key FROM reports.parted_star c", struct(stringField("dp"), bigintField("key"))).build());
    Schema micros = org.apache.avro.LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG));

    for (int generation = 0; generation < 2; generation++) {
      if (generation == 1) {
        parted.updateSchema().addColumn("new_data", org.apache.iceberg.types.Types.StringType.get())
            .moveBefore("new_data", "event_time").commit();
      }
      String scanRow = generation == 0 ? "tracking.parted[id, event_time, datepartition]"
          : "tracking.parted[id, new_data, event_time, datepartition]";
      for (String view : generation == 0 ? Collections.singletonList("parted_star")
          : Arrays.asList("parted_star", "parted_explicit")) {
        Resolution resolution = resolve(provider, "reports", view);
        String context = view + " generation " + generation + "\n" + resolution.trinoSql;
        boolean filtered = view.equals("parted_star");
        assertEquals(resolution.rel.getRowType().getFieldNames(), Arrays.asList("key", "day", "dp"), context);
        assertEquals(relTypes(resolution.rel),
            Arrays.asList(SqlTypeName.BIGINT, SqlTypeName.TIMESTAMP, SqlTypeName.VARCHAR), context);
        assertEquals(relNullability(resolution.rel), Arrays.asList(true, true, true), context);
        assertEquals(outputOrigins(resolution.rel), Arrays.asList(origins("tracking.parted.id"),
            origins("tracking.parted.event_time"), origins("tracking.parted.datepartition")), context);
        assertEquals(scanRows(resolution.rel), Collections.singletonList(scanRow), context);
        assertEquals(filterConjuncts(resolution.rel),
            filtered ? Collections.singletonList("[tracking.parted.id] > 0") : Collections.emptyList(), context);
        assertEquals(trinoSingleTableOutputs(resolution.trino, provider), Arrays.asList("key=tracking.parted.id",
            "day=tracking.parted.event_time", "dp=tracking.parted.datepartition"), context);
        assertEquals(trinoSingleTableWhere(resolution.trino, provider),
            filtered ? Collections.singletonList("tracking.parted.id > 0") : Collections.emptyList(), context);
        Map<String, Schema> expected = new LinkedHashMap<>();
        expected.put("key", Schema.create(Schema.Type.LONG));
        expected.put("day", optional(micros));
        expected.put("dp", optional(Schema.Type.STRING));
        assertEquals(avroFieldNames(resolution.avro), Arrays.asList("key", "day", "dp"), context);
        assertEquals(avroFieldSchemas(resolution.avro), expected, context);
        assertSameAvroFieldLists(resolution.avro,
            ViewToAvroSchemaConverter.create(provider).toAvroSchema("reports", view));
      }
    }
    Resolution parent = resolve(provider, "reports", "parted_parent");
    String context = "parted_parent after addition\n" + parent.trinoSql;
    assertEquals(parent.rel.getRowType().getFieldNames(), Arrays.asList("dp", "key"), context);
    assertEquals(relTypes(parent.rel), Arrays.asList(SqlTypeName.VARCHAR, SqlTypeName.BIGINT), context);
    assertEquals(relNullability(parent.rel), Arrays.asList(true, true), context);
    assertEquals(outputOrigins(parent.rel),
        Arrays.asList(origins("tracking.parted.datepartition"), origins("tracking.parted.id")), context);
    assertEquals(scanRows(parent.rel),
        Collections.singletonList("tracking.parted[id, new_data, event_time, datepartition]"), context);
    assertEquals(trinoSingleTableOutputs(parent.trino, provider),
        Arrays.asList("dp=tracking.parted.datepartition", "key=tracking.parted.id"), context);
    assertEquals(trinoSingleTableWhere(parent.trino, provider), Collections.singletonList("tracking.parted.id > 0"),
        context);
    Map<String, Schema> expected = new LinkedHashMap<>();
    expected.put("dp", optional(Schema.Type.STRING));
    expected.put("key", Schema.create(Schema.Type.LONG));
    assertEquals(avroFieldNames(parent.avro), Arrays.asList("dp", "key"), context);
    assertEquals(avroFieldSchemas(parent.avro), expected, context);
    assertSameAvroFieldLists(parent.avro,
        ViewToAvroSchemaConverter.create(provider).toAvroSchema("reports", "parted_parent"));
  }

  /**
   * A sole unqualified {@code *} over a truly unpartitioned table is the append-only case: after an appended column
   * the view publishes the first stored-width physical columns under its stored names, and a parent star over that
   * named child reads the child's published row. An ordinary query and a legacy Hive view's expanded projection over
   * the same table are unchanged.
   */
  @Test
  public void testDirectStarOverUnpartitionedTableKeepsStoredPrefixAfterAppend() throws Exception {
    org.apache.iceberg.Table plain =
        putTable("tracking", "plain", schemaOf("id", "title"), PartitionSpec.unpartitioned());
    provider.put("reports", "plain_star", sparkView("reports", "plain_star", "SELECT * FROM tracking.plain",
        struct(bigintField("a_id"), stringField("a_title"))).build());
    provider.put("reports", "plain_parent", sparkView("reports", "plain_parent", "SELECT * FROM reports.plain_star",
        struct(bigintField("p_id"), stringField("p_title"))).build());
    provider.put("legacy", "plain_hv",
        hiveView("legacy", "plain_hv", "SELECT id, title FROM tracking.plain", "id", "title"));

    plain.updateSchema().addColumn("added", org.apache.iceberg.types.Types.StringType.get()).commit();
    for (String view : Arrays.asList("plain_star", "plain_parent")) {
      Resolution resolution = resolve(provider, "reports", view);
      String context = view + "\n" + resolution.trinoSql;
      String prefix = view.equals("plain_star") ? "a_" : "p_";
      assertEquals(resolution.rel.getRowType().getFieldNames(), Arrays.asList(prefix + "id", prefix + "title"),
          context);
      assertEquals(relTypes(resolution.rel), Arrays.asList(SqlTypeName.BIGINT, SqlTypeName.VARCHAR), context);
      assertEquals(outputOrigins(resolution.rel),
          Arrays.asList(origins("tracking.plain.id"), origins("tracking.plain.title")), context);
      assertEquals(scanRows(resolution.rel), Collections.singletonList("tracking.plain[id, title, added]"), context);
      assertEquals(trinoSingleTableOutputs(resolution.trino, provider),
          Arrays.asList(prefix + "id=tracking.plain.id", prefix + "title=tracking.plain.title"), context);
      Map<String, Schema> expected = new LinkedHashMap<>();
      expected.put(prefix + "id", optional(Schema.Type.LONG));
      expected.put(prefix + "title", optional(Schema.Type.STRING));
      assertEquals(avroFieldNames(resolution.avro), Arrays.asList(prefix + "id", prefix + "title"), context);
      assertEquals(avroFieldSchemas(resolution.avro), expected, context);
      assertSameAvroFieldLists(resolution.avro,
          ViewToAvroSchemaConverter.create(provider).toAvroSchema("reports", view));
    }
    HiveToRelConverter converter = new HiveToRelConverter(provider);
    assertEquals(converter.convertSql("SELECT * FROM tracking.plain").getRowType().getFieldNames(),
        Arrays.asList("id", "title", "added"));
    assertEquals(converter.convertSql("SELECT * FROM legacy.plain_hv").getRowType().getFieldNames(),
        Arrays.asList("id", "title"));
  }

  @DataProvider(name = "validatedRowMismatch")
  public Object[][] validatedRowMismatch() {
    return new Object[][] { { "name" }, { "type" }, { "nullability" } };
  }

  /**
   * Widening also requires the validated SELECT row to agree with the bound scan, in order, by name, type and
   * nullability, not only by width. The converter's own converter is wrapped so that every root it returns (whether
   * or not it validates the query itself) keeps its real plan, bound scan and visible columns but has its first
   * validated field's name, type or nullability changed: the sole {@code *} over the grown unpartitioned table then
   * gives the ordinary arity reason.
   */
  @Test(dataProvider = "validatedRowMismatch")
  public void testWideningRequiresValidatedRowToMatchBoundScan(String mismatch) throws Exception {
    org.apache.iceberg.Table plain =
        putTable("tracking", "plain", schemaOf("id", "title"), PartitionSpec.unpartitioned());
    provider.put("reports", "plain_star", sparkView("reports", "plain_star", "SELECT * FROM tracking.plain",
        struct(bigintField("a_id"), stringField("a_title"))).build());
    plain.updateSchema().addColumn("added", org.apache.iceberg.types.Types.StringType.get()).commit();
    int[] alteredRoots = new int[1];
    HiveToRelConverter converter = new HiveToRelConverter(provider) {
      private SqlToRelConverter wrapper;

      @Override
      protected SqlToRelConverter getSqlToRelConverter() {
        SqlToRelConverter real = super.getSqlToRelConverter();
        if (wrapper == null) {
          wrapper = new SqlToRelConverter(null, getSqlValidator(), getCalciteCatalogReader(), real.getCluster(),
              getConvertletTable(), SqlToRelConverter.configBuilder().build()) {
            @Override
            public RelRoot convertQuery(SqlNode query, boolean needsValidation, boolean top) {
              alteredRoots[0]++;
              return withValidatedFieldChanged(real.convertQuery(query, needsValidation, top), mismatch);
            }
          };
        }
        return wrapper;
      }
    };

    assertArityReason(expectThrows(RuntimeException.class, () -> converter.convertView("reports", "plain_star")),
        "reports.plain_star", 3, 2);
    assertTrue(alteredRoots[0] > 0, "The view's query went through the wrapped converter");
  }

  /** {@code root} with the first field of its validated row renamed, retyped or with flipped nullability. */
  private static RelRoot withValidatedFieldChanged(RelRoot root, String mismatch) {
    RelDataTypeFactory typeFactory = root.rel.getCluster().getTypeFactory();
    List<String> names = new java.util.ArrayList<>(root.validatedRowType.getFieldNames());
    List<RelDataType> types = new java.util.ArrayList<>();
    for (org.apache.calcite.rel.type.RelDataTypeField field : root.validatedRowType.getFieldList()) {
      types.add(field.getType());
    }
    RelDataType first = types.get(0);
    if (mismatch.equals("name")) {
      names.set(0, "renamed");
    } else if (mismatch.equals("type")) {
      types.set(0,
          typeFactory.createTypeWithNullability(typeFactory.createSqlType(SqlTypeName.VARCHAR), first.isNullable()));
    } else {
      types.set(0, typeFactory.createTypeWithNullability(first, !first.isNullable()));
    }
    RelDataType changed = typeFactory.createStructType(types, names);
    assertNotEquals(changed, root.validatedRowType, "Fixture: the validated row changed");
    return new RelRoot(root.rel, changed, root.kind, root.fields, root.collation);
  }

  /**
   * A {@code t.*} whose filter holds a predicate subquery reads a second table, so it is not a direct star: it
   * publishes positionally at the stored width and gives the ordinary arity reason once its base widens.
   */
  @Test
  public void testStarWithPredicateSubqueryKeepsOrdinaryArityCheck() throws Exception {
    org.apache.iceberg.Table titled =
        putTable("tracking", "titled", schemaOf("id", "title"), PartitionSpec.unpartitioned());
    provider.put("reports", "filtered",
        sparkView("reports", "filtered",
            "SELECT t.* FROM tracking.titled t WHERE t.id IN (SELECT label_id FROM lookup.labels)",
            struct(bigintField("id"), stringField("title"))).build());
    RelNode rel = new HiveToRelConverter(provider).convertView("reports", "filtered");
    assertEquals(rel.getRowType().getFieldNames(), Arrays.asList("id", "title"));
    assertEquals(scannedTables(rel), Arrays.asList("lookup.labels", "tracking.titled"));

    titled.updateSchema().addColumn("added", org.apache.iceberg.types.Types.StringType.get()).commit();
    assertArityReason(
        expectThrows(RuntimeException.class, () -> new HiveToRelConverter(provider).convertView("reports", "filtered")),
        "reports.filtered", 3, 2);
  }

  /**
   * Iceberg's snapshots metadata table forwards its table operations to a partitioned physical base, but it is not
   * that table: its own row resolves (a view selecting {@code snapshot_id} reads the two-part wrapper name), and a
   * star over it wider than the stored schema gives the ordinary arity reason. The base's row has another width and
   * its partition source is its last column, so borrowing the base's facts would wrongly prove a mapping.
   */
  @Test
  public void testMetadataTableStarKeepsOrdinaryArityCheck() throws Exception {
    org.apache.iceberg.Schema baseSchema = schemaOf("id", "new_data", "p");
    org.apache.iceberg.Table base =
        putTable("tracking", "timeline_base", baseSchema, PartitionSpec.builderFor(baseSchema).identity("p").build());
    org.apache.iceberg.Table snapshots = org.apache.iceberg.MetadataTableUtils.createMetadataTableInstance(base,
        org.apache.iceberg.MetadataTableType.SNAPSHOTS);
    assertTrue(snapshots instanceof org.apache.iceberg.HasTableOperations,
        "Fixture: the metadata table exposes the base's table operations");
    provider.put("tracking", "timeline", new IcebergTable(snapshots));
    List<String> wrapperRow =
        Arrays.asList("committed_at", "snapshot_id", "parent_id", "operation", "manifest_list", "summary");
    assertEquals(
        new HiveToRelConverter(provider).convertSql("SELECT * FROM tracking.timeline").getRowType().getFieldNames(),
        wrapperRow, "Fixture: the wrapper's own row");

    provider.put("reports", "timeline_ids", sparkView("reports", "timeline_ids",
        "SELECT snapshot_id FROM tracking.timeline", struct(bigintField("snapshot_id"))).build());
    Resolution ids = resolve(provider, "reports", "timeline_ids");
    assertEquals(ids.rel.getRowType().getFieldNames(), Collections.singletonList("snapshot_id"));
    assertEquals(trinoSingleTableOutputs(ids.trino, provider),
        Collections.singletonList("snapshot_id=tracking.timeline.snapshot_id"), ids.trinoSql);

    provider
        .put("reports", "timeline_star",
            sparkView("reports", "timeline_star", "SELECT * FROM tracking.timeline",
                struct(bigintField("a"), bigintField("b"), bigintField("c"), bigintField("d"), bigintField("e")))
                .build());
    assertArityReason(
        expectThrows(RuntimeException.class,
            () -> new HiveToRelConverter(provider).convertView("reports", "timeline_star")),
        "reports.timeline_star", 6, 5);
  }

  /**
   * Iceberg's default {@code ADD COLUMN} appends after a partition source that ends the row ({@code [id, p]} becomes
   * {@code [id, p, new]}): the sources no longer form the suffix, so the star gives the ordinary arity reason rather
   * than publishing {@code new} under the stored name {@code p}.
   */
  @Test
  public void testColumnAppendedAfterPartitionSourceKeepsOrdinaryArityCheck() throws Exception {
    org.apache.iceberg.Schema schema = schemaOf("id", "p");
    org.apache.iceberg.Table appended =
        putTable("tracking", "appended", schema, PartitionSpec.builderFor(schema).identity("p").build());
    provider.put("reports", "appended_star", sparkView("reports", "appended_star", "SELECT * FROM tracking.appended",
        struct(bigintField("id"), stringField("p"))).build());
    assertEquals(new HiveToRelConverter(provider).convertView("reports", "appended_star").getRowType().getFieldNames(),
        Arrays.asList("id", "p"));

    appended.updateSchema().addColumn("new", org.apache.iceberg.types.Types.StringType.get()).commit();
    assertEquals(
        new HiveToRelConverter(provider).convertSql("SELECT * FROM tracking.appended").getRowType().getFieldNames(),
        Arrays.asList("id", "p", "new"), "Fixture: Iceberg appends after the partition source");
    assertArityReason(
        expectThrows(RuntimeException.class,
            () -> new HiveToRelConverter(provider).convertView("reports", "appended_star")),
        "reports.appended_star", 3, 2);
  }
}
