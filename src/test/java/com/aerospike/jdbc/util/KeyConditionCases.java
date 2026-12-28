package com.aerospike.jdbc.util;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

import static com.aerospike.jdbc.util.Constants.PRIMARY_KEY_COLUMN_NAME;
import static com.aerospike.jdbc.util.TestConfig.TABLE_NAME;
import static java.lang.String.format;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

/**
 * Conditions on {@code __key} with their expected matches, for a group of string keys and a group of
 * integer keys. A key is {@code prefix + tag} or {@code base + tag}; every record stores its tag in {@code str1}.
 * The records with tags {@code "m"} and {@code 0} have {@code int1 = 1}, all others {@code int1 = 0}.
 */
public final class KeyConditionCases {

    public static final List<String> STRING_TAGS = Collections.unmodifiableList(Arrays.asList(
            "a", "b", "m", "z", "B", "\u00e9", "zz", "a b", "\uD83D\uDE00"));
    public static final List<Long> INT_TAGS = Collections.unmodifiableList(Arrays.asList(-5L, 0L, 7L, 300L));

    public static final class Case {
        public final String condition;
        public final List<Object> literalTags;
        public final Set<String> expected;

        private Case(String condition, List<Object> literalTags, Set<String> expected) {
            this.condition = condition;
            this.literalTags = literalTags;
            this.expected = expected;
        }

        @Override
        public String toString() {
            return condition + " " + literalTags;
        }
    }

    private KeyConditionCases() {
    }

    /**
     * In unsigned UTF-8 byte order the tags are: B, a, "a b", b, m, z, zz, \u00e9, U+1F600.
     */
    public static List<Case> stringCases() {
        return Arrays.asList(
                c("__key <> ?", tags("b"), "a", "m", "z", "B", "\u00e9", "zz", "a b", "\uD83D\uDE00"),
                c("__key = ?", tags("\u00e9"), "\u00e9"),
                c("__key < ?", tags("m"), "B", "a", "a b", "b"),
                c("__key <= ?", tags("m"), "B", "a", "a b", "b", "m"),
                c("__key < ?", tags("a"), "B"),
                c("__key > ?", tags("z"), "zz", "\u00e9", "\uD83D\uDE00"),
                c("__key >= ?", tags("z"), "z", "zz", "\u00e9", "\uD83D\uDE00"),
                c("__key >= ?", tags("\uD83D\uDE00"), "\uD83D\uDE00"),
                c("__key BETWEEN ? AND ?", tags("a", "b"), "a", "a b", "b"),
                c("NOT (__key BETWEEN ? AND ?)", tags("a", "z"), "B", "zz", "\u00e9", "\uD83D\uDE00"),
                c("__key > ? OR int1 = 1", tags("z"), "m", "zz", "\u00e9", "\uD83D\uDE00"),
                c("NOT (__key < ? OR __key = ?)", tags("m", "z"), "m", "zz", "\u00e9", "\uD83D\uDE00"),
                // A comparison with a value of another type matches no record.
                c("__key <> ?", tags(5L))
        );
    }

    public static List<Case> intCases() {
        return Arrays.asList(
                c("__key <> ?", tags(0L), "-5", "7", "300"),
                c("__key = ?", tags(7L), "7"),
                c("__key < ?", tags(7L), "-5", "0"),
                c("__key <= ?", tags(7L), "-5", "0", "7"),
                c("__key < ?", tags(-5L)),
                c("__key > ?", tags(0L), "7", "300"),
                c("__key >= ?", tags(-5L), "-5", "0", "7", "300"),
                c("__key BETWEEN ? AND ?", tags(-5L, 7L), "-5", "0", "7"),
                c("NOT (__key BETWEEN ? AND ?)", tags(0L, 7L), "-5", "300"),
                c("__key > ? OR int1 = 1", tags(7L), "0", "300"),
                c("__key <> ?", tags("a"))
        );
    }

    /**
     * Inserts the records of both groups.
     */
    public static void insert(Connection connection, String prefix, long base) throws SQLException {
        String query = format("INSERT INTO %s (%s, int1, str1) VALUES (?, ?, ?)", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);
        try (PreparedStatement statement = connection.prepareStatement(query)) {
            for (String tag : STRING_TAGS) {
                statement.setString(1, prefix + tag);
                statement.setInt(2, tag.equals("m") ? 1 : 0);
                statement.setString(3, tag);
                statement.addBatch();
            }
            for (long tag : INT_TAGS) {
                statement.setLong(1, base + tag);
                statement.setInt(2, tag == 0 ? 1 : 0);
                statement.setString(3, Long.toString(tag));
                statement.addBatch();
            }
            int[] counts = statement.executeBatch();
            assertEquals(counts.length, STRING_TAGS.size() + INT_TAGS.size());
            for (int count : counts) {
                assertEquals(count, 1);
            }
        }
    }

    /**
     * The tags of the records that match {@code __key IN (group) AND (condition)}.
     * The count of the same WHERE clause is asserted to be the number of tags.
     */
    public static Set<String> selectKeyed(Connection connection, List<Object> keys, Case c,
                                          Function<Object, Object> toValue) throws SQLException {
        StringBuilder in = new StringBuilder();
        for (int i = 0; i < keys.size(); i++) {
            in.append(i == 0 ? "?" : ", ?");
        }
        String where = format("WHERE %s IN (%s) AND (%s)", PRIMARY_KEY_COLUMN_NAME, in, c.condition);
        List<Object> params = new ArrayList<>(keys);
        for (Object tag : c.literalTags) {
            params.add(toValue.apply(tag));
        }
        Set<String> tags = selectTags(connection, format("SELECT str1 FROM %s %s", TABLE_NAME, where), params);
        assertEquals(count(connection, format("SELECT count(*) FROM %s %s", TABLE_NAME, where), params),
                tags.size(), "count " + c);
        return tags;
    }

    /**
     * The tags of the records of the group that match {@code condition} in a scan, where the server evaluates
     * the key conditions against the stored keys.
     */
    public static Set<String> selectScan(Connection connection, Set<String> groupTags, Case c,
                                         Function<Object, Object> toValue) throws SQLException {
        List<Object> params = new ArrayList<>();
        for (Object tag : c.literalTags) {
            params.add(toValue.apply(tag));
        }
        Set<String> tags = selectTags(connection, format("SELECT str1 FROM %s WHERE %s", TABLE_NAME, c.condition),
                params);
        tags.retainAll(groupTags);
        return tags;
    }

    public static Set<String> stringGroupTags() {
        return new HashSet<>(STRING_TAGS);
    }

    public static Set<String> intGroupTags() {
        Set<String> tags = new HashSet<>();
        for (long tag : INT_TAGS) {
            tags.add(Long.toString(tag));
        }
        return tags;
    }

    private static Set<String> selectTags(Connection connection, String query, List<Object> params)
            throws SQLException {
        Set<String> tags = new HashSet<>();
        try (PreparedStatement statement = prepare(connection, query, params);
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                assertTrue(tags.add(resultSet.getString("str1")), "duplicate row in " + query);
            }
        }
        return tags;
    }

    private static int count(Connection connection, String query, List<Object> params) throws SQLException {
        try (PreparedStatement statement = prepare(connection, query, params);
             ResultSet resultSet = statement.executeQuery()) {
            assertTrue(resultSet.next());
            return resultSet.getInt(1);
        }
    }

    private static PreparedStatement prepare(Connection connection, String query, List<Object> params)
            throws SQLException {
        PreparedStatement statement = connection.prepareStatement(query);
        for (int i = 0; i < params.size(); i++) {
            statement.setObject(i + 1, params.get(i));
        }
        return statement;
    }

    private static List<Object> tags(Object... tags) {
        return Arrays.asList(tags);
    }

    private static Case c(String condition, List<Object> literalTags, String... expected) {
        return new Case(condition, literalTags, new LinkedHashSet<>(Arrays.asList(expected)));
    }
}
