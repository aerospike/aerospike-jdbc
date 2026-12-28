package com.aerospike.jdbc.predicate;

import com.aerospike.client.exp.Exp;
import com.aerospike.client.query.Filter;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Optional;

public class QueryPredicateList extends QueryPredicateBase {

    private final Operator operator;
    private final Object[] values;

    public QueryPredicateList(String binName, Operator operator, Object[] values) {
        super(binName, getValueType(values[0]));
        this.operator = operator;
        this.values = values;
    }

    @Override
    public Exp toFilterExpression(boolean withPrimaryKey) {
        if (isPrimaryKeyPredicate() && !withPrimaryKey) {
            return null;
        }
        Exp[] equalities = Arrays.stream(values)
                .map(v -> Exp.eq(buildLeftExp(), getValueExp(v)))
                .toArray(Exp[]::new);
        // The server rejects an OR with a single operand.
        return equalities.length == 1 ? equalities[0] : operator.exp(equalities);
    }

    @Override
    public KeyedCondition bindKey(Object key) {
        if (!isPrimaryKeyIn()) {
            return KeyedCondition.residual(toFilterExpression(true));
        }
        boolean undecided = false;
        for (Object value : values) {
            Boolean same = PrimaryKeySupport.sameKey(key, value);
            if (same == null) {
                undecided = true;
            } else if (same) {
                return KeyedCondition.TRUE;
            }
        }
        return undecided ? KeyedCondition.residual(toFilterExpression(true)) : KeyedCondition.FALSE;
    }

    @Override
    public Optional<Filter> toFilter(String binName) {
        return Optional.empty();
    }

    @Override
    public boolean isIndexable() {
        return false;
    }

    @Override
    @Deprecated
    public Collection<Object> getPrimaryKeys() {
        if (!isPrimaryKeyIn()) {
            return Collections.emptyList();
        }
        return Collections.unmodifiableList(PrimaryKeySupport.distinct(Arrays.asList(values)));
    }

    private boolean isPrimaryKeyIn() {
        return isPrimaryKeyPredicate() && operator == OperatorVarArgs.IN;
    }
}
