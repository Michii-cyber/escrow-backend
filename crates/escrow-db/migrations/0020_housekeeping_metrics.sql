-- Rows removed by each housekeeping step, runs and failures, added to by every worker and read by any API instance (#341).
CREATE TABLE housekeeping_metrics (
    step   TEXT   NOT NULL,
    series TEXT   NOT NULL,
    value  BIGINT NOT NULL,
    PRIMARY KEY (step, series)
);
