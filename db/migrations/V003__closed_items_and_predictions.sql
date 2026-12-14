ALTER TABLE items
    ADD COLUMN is_closed boolean NOT NULL DEFAULT false,
    ADD COLUMN prediction_result boolean,
    ADD CONSTRAINT closed_item_has_no_prediction CHECK (NOT is_closed OR prediction_result IS NULL);

CREATE INDEX moderation_results_item_id_idx ON moderation_results (item_id);
