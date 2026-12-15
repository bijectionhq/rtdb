import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Types;
import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

import org.postgresql.PGConnection;
import org.postgresql.PGStatement;

class JdbcAcceptance {
    interface Probe {
        void run(Connection connection) throws SQLException;
    }

    static void require(boolean ok, String message) {
        if (!ok) throw new AssertionError(message);
    }

    static void prepared(Connection connection) throws SQLException {
        var query = "SELECT CAST(? AS BIGINT) AS n, CAST(? AS VARCHAR) AS label";
        try (var statement = connection.prepareStatement(query)) {
            var pg = statement.unwrap(PGStatement.class);
            pg.setPrepareThreshold(1);
            for (long n : new long[]{Long.MIN_VALUE, 0, Long.MAX_VALUE}) {
                statement.setLong(1, n);
                String label = "O'Brien · café 🚲";
                if (n == 0) statement.setNull(2, Types.VARCHAR);
                else statement.setString(2, label);
                try (var rows = statement.executeQuery()) {
                    require(pg.isUseServerPrepare(), "named server preparation disabled");
                    var metadata = rows.getMetaData();
                    require(metadata.getColumnCount() == 2, "column count");
                    require(metadata.getColumnLabel(1).equals("n"), "column label");
                    require(metadata.getColumnType(1) == Types.BIGINT, "BIGINT result type");
                    require(rows.next() && rows.getLong("n") == n && !rows.wasNull(), "signed BIGINT");
                    String text = rows.getString("label");
                    require(rows.wasNull() == (n == 0), "null indicator");
                    require(n == 0 ? text == null : label.equals(text), "rebound Unicode text");
                    require(!rows.next(), "unexpected second row");
                }
            }
        }
    }

    static void xtql(Connection connection) throws SQLException {
        var query = "SELECT t.v FROM (XTQL ($$(fn [arg] (rel [{:v arg}] [v]))$$, ?)) t";
        try (var statement = connection.prepareStatement(query)) {
            statement.unwrap(PGStatement.class).setPrepareThreshold(1);
            for (long n : new long[]{42, -7, 4294967296L}) {
                statement.setLong(1, n);
                try (var rows = statement.executeQuery()) {
                    require(rows.next() && rows.getLong("v") == n && !rows.wasNull(), "XTQL argument");
                    require(!rows.next(), "unexpected XTQL row");
                }
            }
        }
    }

    static void expect(Connection connection, String sql, Long... expected) throws SQLException {
        try (var statement = connection.createStatement(); var rows = statement.executeQuery(sql)) {
            for (Long n : expected) {
                require(rows.next(), "missing row in " + sql);
                long actual = rows.getLong(1);
                require(rows.wasNull() ? n == null : n != null && actual == n, "unexpected value in " + sql);
            }
            require(!rows.next(), "extra row in " + sql);
        }
    }

    static void sets(Connection connection) throws SQLException {
        String left = "SELECT n FROM (VALUES (1), (2), (2), (2), (NULL), (NULL)) AS l(n) ";
        String right = " SELECT n FROM (VALUES (2), (2), (NULL)) AS r(n) ORDER BY n NULLS LAST";
        expect(connection, left + "INTERSECT" + right, 2L, null);
        expect(connection, left + "EXCEPT" + right, 1L);
        expect(connection, left + "INTERSECT ALL" + right, 2L, 2L, null);
        expect(connection, left + "EXCEPT ALL" + right, 1L, 2L, null);
    }

    static void cursor(Connection connection) throws SQLException {
        connection.setAutoCommit(false);
        try (var statement = connection.prepareStatement(
                "SELECT n FROM (VALUES (7), (1), (6), (2), (5), (3), (4)) AS t(n) ORDER BY n")) {
            statement.setFetchSize(2);
            try (var rows = statement.executeQuery()) {
                for (int n = 1; n <= 7; n++) {
                    require(rows.next() && rows.getInt(1) == n, "cursor row " + n);
                }
                require(!rows.next(), "extra cursor row");
            }
        } finally {
            connection.rollback();
        }
    }

    static void transit(Connection connection) throws SQLException {
        String table = "transit_" + UUID.randomUUID().toString().replace("-", "");
        String sql = "COPY " + table + " FROM STDIN WITH (FORMAT 'transit-json')";
        var manager = connection.unwrap(PGConnection.class).getCopyAPI();
        var copy = manager.copyIn(sql);
        byte[] payload = ("[\"^ \",\"~:xt/id\",1,\"~:n\",10]" +
                          "[\"^ \",\"_id\",2,\"n\",20]").getBytes(StandardCharsets.UTF_8);
        for (int i = 0; i < payload.length; i += 7) {
            copy.writeToCopy(payload, i, Math.min(7, payload.length - i));
        }
        require(copy.endCopy() == 2, "committed COPY count");
        String read = "SELECT n FROM " + table + " ORDER BY _id";
        expect(connection, read, 10L, 20L);
        var cancelled = manager.copyIn(sql);
        byte[] extra = "[\"^ \",\"_id\",3,\"n\",30]".getBytes(StandardCharsets.UTF_8);
        cancelled.writeToCopy(extra, 0, extra.length);
        cancelled.cancelCopy();
        expect(connection, read, 10L, 20L);
    }

    static void history(Connection connection) throws SQLException {
        String table = "jdbc_" + UUID.randomUUID().toString().replace("-", "");
        try (var insert = connection.prepareStatement(
                "INSERT INTO " + table + " (_id, v, _valid_from) VALUES (?, ?, DATE '2020-01-01')")) {
            connection.setAutoCommit(false);
            try {
                insert.setLong(1, 1);
                insert.setLong(2, 10);
                insert.executeUpdate();
                connection.commit();
                insert.setLong(1, 2);
                insert.setLong(2, 99);
                insert.executeUpdate();
                connection.rollback();
            } catch (SQLException failure) {
                connection.rollback();
                throw failure;
            }
            connection.setAutoCommit(true);
        }
        String read = "SELECT v FROM " + table + " FOR VALID_TIME AS OF DATE ";
        expect(connection, read + "'2021-01-01'", 10L);
        OffsetDateTime original;
        try (var statement = connection.createStatement()) {
            try (var rows = statement.executeQuery("SELECT _system_from FROM " + table +
                    " FOR ALL VALID_TIME FOR ALL SYSTEM_TIME")) {
                require(rows.next(), "missing initial system timestamp");
                original = rows.getObject(1, OffsetDateTime.class);
                require(original != null && !rows.next(), "expected only the committed row");
            }
            statement.executeUpdate("UPDATE " + table + " FOR PORTION OF VALID_TIME FROM DATE '2021-01-01' " +
                    "TO DATE '2022-01-01' SET v = 12 WHERE _id = 1");
        }
        expect(connection, read + "'2021-01-01'", 12L);
        expect(connection, read + "'2022-01-01'", 10L);
        try (var before = connection.prepareStatement(read + "'2021-01-01' FOR SYSTEM_TIME AS OF ?")) {
            before.setObject(1, original);
            try (var rows = before.executeQuery()) {
                require(rows.next() && rows.getLong(1) == 10 && !rows.next(), "pre-correction snapshot");
            }
        }
    }

    public static void main(String[] args) throws SQLException {
        var probes = new LinkedHashMap<String, Probe>();
        probes.put("prepared", JdbcAcceptance::prepared);
        probes.put("xtql", JdbcAcceptance::xtql);
        probes.put("sets", JdbcAcceptance::sets);
        probes.put("cursor", JdbcAcceptance::cursor);
        probes.put("transit", JdbcAcceptance::transit);
        probes.put("history", JdbcAcceptance::history);
        var selected = args.length == 0 ? List.copyOf(probes.keySet()) : List.of(args);
        require(probes.keySet().containsAll(selected), "choose from " + probes.keySet());
        String url = System.getenv("JDBC_URL");
        require(url != null && url.startsWith("jdbc:postgresql:"), "set JDBC_URL for a disposable database");
        var options = new Properties();
        options.setProperty("connectTimeout", "10");
        options.setProperty("socketTimeout", "30");
        int failures = 0;
        for (String name : selected) {
            try (var connection = DriverManager.getConnection(url, options)) {
                probes.get(name).run(connection);
                System.out.println("PASS " + name);
            } catch (SQLException | AssertionError failure) {
                failures++;
                System.err.println("FAIL " + name + " " + failure);
            }
        }
        if (failures != 0) System.exit(1);
    }
}
