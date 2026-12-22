package org.libpetri.adk.net;

import com.google.genai.types.Content;

/** The code java/README.md's blueprint names. */
public final class Answers {

    private Answers() {}

    public record Draft(String text) {}

    public static Draft fast(Content question) {
        return new Draft("fast: " + question.text());
    }

    public static Draft thorough(Content question) throws InterruptedException {
        Thread.sleep(400);
        return new Draft("thorough: " + question.text());
    }
}
