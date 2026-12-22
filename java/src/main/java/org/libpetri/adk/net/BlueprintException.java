package org.libpetri.adk.net;

import javax.annotation.Nullable;
import org.libpetri.adk.Experimental;

/** A blueprint that cannot be loaded: where (its YAML key path), what is wrong, and the fix if one is known. */
@Experimental
public final class BlueprintException extends IllegalArgumentException {

    private static final long serialVersionUID = 1L;

    private final String path;
    private final String problem;

    BlueprintException(String path, String problem, @Nullable String fix) {
        this(null, path, problem, fix, null);
    }

    private BlueprintException(@Nullable String source, String path, String problem, @Nullable String fix,
                               @Nullable Throwable cause) {
        super((source == null ? "" : source + ": ") + (path.isEmpty() ? "" : path + ": ") + problem
                + (fix == null ? "" : ". Fix: " + fix), cause);
        this.path = path;
        this.problem = problem + (fix == null ? "" : ". Fix: " + fix);
    }

    /** This error, naming the file it is in. */
    BlueprintException in(String source) {
        return new BlueprintException(source, path, problem, null, getCause());
    }

    BlueprintException causedBy(Throwable cause) {
        return new BlueprintException(null, path, problem, null, cause);
    }

    /** The key path of the entry at fault, such as {@code transitions.Race_Start.in[0]}; empty for the whole file. */
    public String path() {
        return path;
    }
}
