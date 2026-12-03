package dsoc.client;

/**
 * The outcome of a compare-and-set.
 *
 * @param succeeded whether the register held the expected revision and was written
 * @param revision the register's new revision if it succeeded, otherwise its current revision
 *     (0 if absent)
 */
public record CompareAndSetResult(boolean succeeded, long revision) {}
