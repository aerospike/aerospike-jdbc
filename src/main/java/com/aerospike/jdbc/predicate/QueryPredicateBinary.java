package com.aerospike.jdbc.predicate;

import com.aerospike.client.exp.Exp;
import com.aerospike.client.query.Filter;

import java.util.Collection;
import java.util.Collections;
import java.util.Optional;

public class QueryPredicateBinary extends QueryPredicateBase {

    private final Operator operator;
    private final Object value;

    public QueryPredicateBinary(String binName, Operator operator, Object value) {
        super(binName, getValueType(value));
        this.operator = operator;
        this.value = value;
    }

    @Override
    public Exp toFilterExpression(boolean withPrimaryKey) {
        if (isPrimaryKeyPredicate() && !withPrimaryKey) {
            return null;
        }
        return operator.exp(buildLeftExp(), getValueExp(value));
    }

    @Override
    public KeyedCondition bindKey(Object key) {
        Boolean result = isPrimaryKeyPredicate() ? evaluate(key) : null;
        return result == null
                ? KeyedCondition.residual(toFilterExpression(true))
                : KeyedCondition.of(result);
    }

    private Boolean evaluate(Object key) {
        if (operator == OperatorBinary.EQ || operator == OperatorBinary.NE) {
            Boolean same = PrimaryKeySupport.sameKey(key, value);
            return same == null ? null : same == (operator == OperatorBinary.EQ);
        }
        Integer comparison = PrimaryKeySupport.compareKey(key, value);
        if (comparison == null) {
            return null;
        }
        if (operator == OperatorBinary.LT) {
            return comparison < 0;
        } else if (operator == OperatorBinary.LE) {
            return comparison <= 0;
        } else if (operator == OperatorBinary.GT) {
            return comparison > 0;
        } else if (operator == OperatorBinary.GE) {
            return comparison >= 0;
        }
        return null;
    }

    @Override
    public Optional<Filter> toFilter(String binName) {
        if (binName.equals(this.binName) && operator == OperatorBinary.EQ) {
            if (valueType == Exp.Type.INT) {
                return Optional.of(Filter.equal(binName, (long) value));
            } else if (valueType == Exp.Type.STRING) {
                return Optional.of(Filter.equal(binName, (String) value));
            }
        }
        return Optional.empty();
    }

    @Override
    @Deprecated
    public Collection<Object> getPrimaryKeys() {
        if (isPrimaryKeyPredicate() && operator == OperatorBinary.EQ) {
            return Collections.singletonList(value);
        }
        return Collections.emptyList();
    }
}
