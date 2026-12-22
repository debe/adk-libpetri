package org.libpetri.adk.net;

import org.libpetri.adk.Experimental;
import org.libpetri.smt.SmtVerificationResult;

/**
 * One {@code prove:} claim's verdict. Read {@link #proven()}: an unknown is
 * not a proof.
 *
 * @param label  the claim's {@code label:}, or one made from the claim
 * @param scope  what the claim assumed about the input, for example
 *               {@code userIn seeded with 1}: a claim proven for one input
 *               says nothing about a second
 * @param result libpetri's result
 */
@Experimental
public record NetProof(String label, String scope, SmtVerificationResult result) {

    public boolean proven() {
        return result.isProven();
    }

    public boolean violated() {
        return result.isViolated();
    }
}
