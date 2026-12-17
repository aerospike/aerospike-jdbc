package com.aerospike.jdbc.predicate;

import com.aerospike.client.exp.Exp;

/**
 * The value of a predicate for a record whose primary key is known: {@code TRUE}, {@code FALSE}, or a residual
 * filter expression that the server must evaluate.
 *
 * @see QueryPredicate#bindKey(Object)
 */
public final class KeyedCondition {

    public static final KeyedCondition TRUE = new KeyedCondition(null);
    public static final KeyedCondition FALSE = new KeyedCondition(null);

    private final Exp residual;

    private KeyedCondition(Exp residual) {
        this.residual = residual;
    }

    /**
     * A condition the server must evaluate; {@code TRUE} if {@code exp} is {@code null}.
     */
    public static KeyedCondition residual(Exp exp) {
        return exp == null ? TRUE : new KeyedCondition(exp);
    }

    public static KeyedCondition of(boolean value) {
        return value ? TRUE : FALSE;
    }

    public KeyedCondition and(KeyedCondition other) {
        if (isFalse() || other.isFalse()) {
            return FALSE;
        }
        if (isTrue()) {
            return other;
        }
        if (other.isTrue()) {
            return this;
        }
        return new KeyedCondition(Exp.and(residual, other.residual));
    }

    public KeyedCondition or(KeyedCondition other) {
        if (isTrue() || other.isTrue()) {
            return TRUE;
        }
        if (isFalse()) {
            return other;
        }
        if (other.isFalse()) {
            return this;
        }
        return new KeyedCondition(Exp.or(residual, other.residual));
    }

    public KeyedCondition not() {
        if (isTrue()) {
            return FALSE;
        }
        if (isFalse()) {
            return TRUE;
        }
        return new KeyedCondition(Exp.not(residual));
    }

    public boolean isTrue() {
        return this == TRUE;
    }

    public boolean isFalse() {
        return this == FALSE;
    }

    /**
     * The expression the server must evaluate, or {@code null} if the condition is {@code TRUE} or {@code FALSE}.
     */
    public Exp getResidual() {
        return residual;
    }

    @Override
    public String toString() {
        if (isTrue()) {
            return "TRUE";
        }
        return isFalse() ? "FALSE" : "RESIDUAL";
    }
}
