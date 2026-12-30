-- SPDX-License-Identifier: Apache-2.0
-- older builds: no, they would let an account log in that is still pending
-- Where a user's row stands in the user record (GATEWAY_USER_RECORD_DIR, docs/user-record.md).
--
-- recorded_in is the id of the record file that holds the row, NULL while none does. pending is a registration that
-- was never confirmed to anybody: its row was written, its record not yet. Such an account cannot log in; the
-- gateway finishes it. A row from before this file is not pending.
ALTER TABLE users
    ADD COLUMN recorded_in TEXT CHECK (recorded_in ~ '^[0-9a-f]{32}$'),
    ADD COLUMN pending BOOLEAN NOT NULL DEFAULT FALSE,
    ADD CONSTRAINT users_pending_not_recorded CHECK (NOT (pending AND recorded_in IS NOT NULL));

-- What this database knows of each record file: how many user records it had when every one of them had its row here, and
-- the users of the one write that may have followed. A file with more than that holds users this database lacks (it is
-- new, or was put back from an older backup): the gateway registers nobody then. A load of the users writes it too.
CREATE TABLE user_record_files (
    file TEXT PRIMARY KEY CHECK (file ~ '^[0-9a-f]{32}$'),
    users BIGINT NOT NULL CHECK (users >= 0),
    writing BIGINT[] NOT NULL DEFAULT '{}'
);

-- rows no file holds: almost always none
CREATE INDEX users_unrecorded ON users (user_id) WHERE recorded_in IS NULL;
