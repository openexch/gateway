-- SPDX-License-Identifier: Apache-2.0
-- older builds: no, they do not know the range
-- New users get an id from 1000000 to 999999999. The range of V001 (100000 to 899999) ended at 800000 users.
--
-- No row changes: an id given out before stays with its user. The ids between the two ranges stay free of users; the
-- simulator has 900001 to 900999. After a restore the sequence still goes above the highest userId the core knows
-- (V001), and never below this range.
ALTER SEQUENCE demo_user_seq MINVALUE 1000000 MAXVALUE 999999999 START 1000000 RESTART;
