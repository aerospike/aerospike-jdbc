package com.aerospike.jdbc.predicate;

import com.aerospike.client.exp.Exp;
import com.aerospike.client.query.Filter;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class QueryPredicateBoolean implements QueryPredicate {

    private final QueryPredicate left;
    private final Operator operator;
    private final QueryPredicate right;

    public QueryPredicateBoolean(
            QueryPredicate left,
            Operator operator,
            QueryPredicate right
    ) {
        this.left = left;
        this.operator = operator;
        this.right = right;
    }

    @SuppressWarnings("OptionalUsedAsFieldOrParameterType")
    private static <T> Optional<T> or(Optional<T> optional, Optional<T> fallback) {
        return optional.isPresent() ? optional : fallback;
    }

    @Override
    public Exp toFilterExpression(boolean withPrimaryKey) {
        Exp leftExp = left.toFilterExpression(withPrimaryKey);
        Exp rightExp = right.toFilterExpression(withPrimaryKey);
        if (leftExp == null || rightExp == null) {
            return leftExp == null ? rightExp : leftExp;
        }
        return operator.exp(leftExp, rightExp);
    }

    @Override
    public KeyedCondition bindKey(Object key) {
        if (operator == OperatorBinary.AND) {
            return left.bindKey(key).and(right.bindKey(key));
        } else if (operator == OperatorBinary.OR) {
            return left.bindKey(key).or(right.bindKey(key));
        }
        return KeyedCondition.residual(toFilterExpression(true));
    }

    @Override
    public Optional<Filter> toFilter(String binName) {
        if (isIndexable()) {
            // TODO: support range filters
            return or(
                    left.toFilter(binName),
                    right.toFilter(binName)
            );
        }
        return Optional.empty();
    }

    @Override
    public boolean isIndexable() {
        return operator == OperatorBinary.AND && (left.isIndexable() || right.isIndexable());
    }

    @Override
    public List<String> getBinNames() {
        if (isIndexable()) {
            return Stream.concat(left.getBinNames().stream(), right.getBinNames().stream())
                    .collect(Collectors.toList());
        }
        return Collections.emptyList();
    }

    @Override
    @Deprecated
    public Collection<Object> getPrimaryKeys() {
        return primaryKeyRestriction().orElse(Collections.emptyList());
    }

    @Override
    public Optional<Collection<Object>> primaryKeyRestriction() {
        if (operator != OperatorBinary.AND) {
            return Optional.empty();
        }
        Optional<Collection<Object>> leftKeys = left.primaryKeyRestriction();
        Optional<Collection<Object>> rightKeys = right.primaryKeyRestriction();
        if (!leftKeys.isPresent()) {
            return rightKeys;
        }
        if (!rightKeys.isPresent()) {
            return leftKeys;
        }
        // Both sides restrict the key: only the keys that satisfy both remain.
        return Optional.of(Collections.unmodifiableList(
                PrimaryKeySupport.intersect(leftKeys.get(), rightKeys.get())));
    }
}
