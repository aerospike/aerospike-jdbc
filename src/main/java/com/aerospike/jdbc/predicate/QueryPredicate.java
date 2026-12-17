package com.aerospike.jdbc.predicate;

import com.aerospike.client.exp.Exp;
import com.aerospike.client.query.Filter;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

public interface QueryPredicate {

    Exp toFilterExpression(boolean withPrimaryKey);

    Optional<Filter> toFilter(String binName);

    boolean isIndexable();

    List<String> getBinNames();

    /**
     * Evaluates this predicate for the record addressed by {@code key}. Conditions on the key that the driver can
     * decide are replaced by their value; everything else is left to the server.
     * <p>
     * A condition on the key is decided only when the server would decide it the same way for a record that
     * stores that key, so the result does not depend on whether the key is stored.
     *
     * @param key the primary key of the addressed record
     * @return {@code TRUE}, {@code FALSE}, or the filter expression the server must evaluate
     */
    default KeyedCondition bindKey(Object key) {
        return KeyedCondition.residual(toFilterExpression(true));
    }

    /**
     * Returns the primary keys that this predicate restricts the records to.
     * For an AND predicate, the result is the intersection of the key sets.
     * An empty list means either no key restriction or that no key can match.
     *
     * @return the restricted primary keys, or an empty list
     * @deprecated use {@link #primaryKeyRestriction()} to distinguish no restriction from no matching key
     */
    @Deprecated
    default Collection<Object> getPrimaryKeys() {
        return Collections.emptyList();
    }

    /**
     * The primary keys this predicate restricts the records to, or empty if it does not restrict the key.
     * A present but empty collection means that no key satisfies the predicate.
     */
    default Optional<Collection<Object>> primaryKeyRestriction() {
        Collection<Object> keys = getPrimaryKeys();
        return keys.isEmpty() ? Optional.empty() : Optional.of(keys);
    }
}
