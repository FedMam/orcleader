package org.graphtreeheap.orcleader;

/** Keeps the original entry point working while the CLI lives in {@code cli}. */
public final class Main {

    private Main() {
    }

    public static void main(String[] args) {
        org.graphtreeheap.orcleader.cli.Main.main(args);
    }
}
