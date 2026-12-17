package com.aerospike.jdbc.query;

import com.aerospike.client.exp.Exp;
import com.aerospike.client.exp.Expression;
import com.aerospike.jdbc.model.AerospikeQuery;
import com.aerospike.jdbc.predicate.KeyedCondition;
import com.aerospike.jdbc.predicate.QueryPredicate;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

/**
 * The records a command addresses by primary key, each with the filter the server must still apply.
 * <p>
 * The WHERE clause is evaluated for every key of {@link AerospikeQuery#primaryKeyRestriction()}. Keys for which
 * it is false are dropped; conditions on the key that the driver decides are left out of the filter.
 */
final class KeyedTargets {

    static final class Target {
        private final Object key;
        private final Expression filter;

        private Target(Object key, Expression filter) {
            this.key = key;
            this.filter = filter;
        }

        Object getKey() {
            return key;
        }

        /**
         * The filter for this record, or {@code null} if the WHERE clause holds for it.
         */
        Expression getFilter() {
            return filter;
        }
    }

    private final List<Target> targets;
    private final Map<Expression, Object> policies = new HashMap<>();

    private KeyedTargets(List<Target> targets) {
        this.targets = Collections.unmodifiableList(targets);
    }

    /**
     * The records the query addresses by primary key, or empty if the query does not restrict the key and
     * must scan. Present but empty if no addressed record can match.
     */
    static Optional<KeyedTargets> of(AerospikeQuery query) {
        Optional<Collection<Object>> restriction = query.primaryKeyRestriction();
        if (!restriction.isPresent()) {
            return Optional.empty();
        }
        QueryPredicate predicate = query.getPredicate();
        List<Target> targets = new ArrayList<>(restriction.get().size());
        for (Object key : restriction.get()) {
            KeyedCondition condition = predicate.bindKey(key);
            if (!condition.isFalse()) {
                Exp residual = condition.getResidual();
                targets.add(new Target(key, residual == null ? null : Exp.build(residual)));
            }
        }
        return Optional.of(new KeyedTargets(targets));
    }

    boolean isEmpty() {
        return targets.isEmpty();
    }

    int size() {
        return targets.size();
    }

    List<Target> targets() {
        return targets;
    }

    /**
     * The policy for {@code filter}, built by {@code factory} once per distinct filter. Records with the same
     * filter share the policy instance, which lets the client send it once per batch. All calls on one instance
     * must use factories of the same policy type.
     */
    @SuppressWarnings("unchecked")
    <P> P policy(Expression filter, Function<Expression, P> factory) {
        return (P) policies.computeIfAbsent(filter, factory);
    }
}
