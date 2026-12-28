package com.aerospike.jdbc;

import org.testng.annotations.Test;

import java.util.Arrays;

import static com.aerospike.jdbc.AerospikePreparedStatement.parametersToString;
import static org.testng.Assert.assertEquals;

public class AerospikePreparedStatementLogTest {

    @Test
    public void testShortParametersAsArraysToString() {
        Object[] parameters = {"k1", 1L, null, Arrays.asList(1, 2), xs(1024)};
        assertEquals(parametersToString(parameters), Arrays.toString(parameters));
    }

    @Test
    public void testNoParameters() {
        assertEquals(parametersToString(new Object[0]), "[]");
    }

    @Test
    public void testLongParameterShortened() {
        String logged = parametersToString(new Object[]{"k1", xs(2 * 1024 * 1024), 5});
        assertEquals(logged, "[k1, " + xs(1024) + "... (2097152 chars), 5]");
    }

    private static String xs(int length) {
        char[] chars = new char[length];
        Arrays.fill(chars, 'x');
        return new String(chars);
    }
}
