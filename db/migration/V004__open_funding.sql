-- SPDX-License-Identifier: Apache-2.0
-- older builds: no, they send a registration deposit without looking at these notes
-- Registration deposits that are not settled, by asset id.
--
-- open_funding: surely not booked and nothing on its way; it may be sent again.
-- sent_funding: sent, its end not known. It is never sent again by a gateway: the core remembers a request only for a
-- while, and a repeat after that would book a second time.
--
-- An entry moves from open to sent in one statement before its deposit is sent, so that of several gateways one gets
-- it and a stop at any point leaves it on the safe side. It goes back only after an answer that says it was not booked.
ALTER TABLE users
    ADD COLUMN open_funding INTEGER[] NOT NULL DEFAULT '{}',
    ADD COLUMN sent_funding INTEGER[] NOT NULL DEFAULT '{}';

-- almost always none
CREATE INDEX users_sent_funding ON users (user_id) WHERE sent_funding <> '{}';
