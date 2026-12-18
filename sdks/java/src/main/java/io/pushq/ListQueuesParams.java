package io.pushq;

/** Optional filters and pagination for {@link Pushq#listQueues}. */
public final class ListQueuesParams {

    private final String namePrefix;
    private final Integer pageSize;
    private final String pageToken;
    private final String state;
    private final Boolean taskCounts;

    private ListQueuesParams(Builder b) {
        this.namePrefix = b.namePrefix;
        this.pageSize = b.pageSize;
        this.pageToken = b.pageToken;
        this.state = b.state;
        this.taskCounts = b.taskCounts;
    }

    public static Builder builder() {
        return new Builder();
    }

    public String getNamePrefix() {
        return namePrefix;
    }

    public Integer getPageSize() {
        return pageSize;
    }

    public String getPageToken() {
        return pageToken;
    }

    /** Run-state filter: {@code running}, {@code paused} or {@code disabled}; null = all. */
    public String getState() {
        return state;
    }

    /** Whether each queue's {@link Queue#getTaskCount()} is requested; null = not sent. */
    public Boolean getTaskCounts() {
        return taskCounts;
    }

    public static final class Builder {
        private String namePrefix;
        private Integer pageSize;
        private String pageToken;
        private String state;
        private Boolean taskCounts;

        private Builder() {
        }

        public Builder namePrefix(String namePrefix) {
            this.namePrefix = namePrefix;
            return this;
        }

        /** Max queues per page (server max 1000, default 100). */
        public Builder pageSize(int pageSize) {
            this.pageSize = pageSize;
            return this;
        }

        /** {@code nextPageToken} from the previous page. */
        public Builder pageToken(String pageToken) {
            this.pageToken = pageToken;
            return this;
        }

        /** Only queues in this run state: {@code running}, {@code paused} or {@code disabled}. */
        public Builder state(String state) {
            this.state = state;
            return this;
        }

        /**
         * Include each queue's unfinished task count ({@link Queue#getTaskCount()}).
         * Costs the server a count per queue, so it is off by default.
         */
        public Builder taskCounts(boolean taskCounts) {
            this.taskCounts = taskCounts;
            return this;
        }

        public ListQueuesParams build() {
            return new ListQueuesParams(this);
        }
    }
}
