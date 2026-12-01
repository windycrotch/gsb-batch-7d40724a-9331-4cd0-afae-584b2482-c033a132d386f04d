-- Durable session teardown ledger.
--
-- A row exists for exactly as long as an unexpected disconnect (network drop,
-- process crash, normal logout) has not been fully reconciled across the three
-- places that must agree: accounts.isLogedIn, characters.channelID and the
-- world server's online roster. Expected channel/cash-shop migrations never
-- create a row (the account stays logged in and no offline broadcast is sent).
--
-- One row per character: an INSERT ... ON DUPLICATE KEY UPDATE upsert makes
-- re-triggering the teardown idempotent. Rows are deleted once every effect has
-- been durably applied. A row that stays behind (because a write kept failing)
-- is the residual state the login flow recognises: it blocks new logins for the
-- account until a recovery sweep finishes the work.
CREATE TABLE IF NOT EXISTS `session_terminations` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `accountID` int(10) unsigned NOT NULL,
  `characterID` int NOT NULL,
  `worldID` tinyint unsigned NOT NULL DEFAULT '0',
  `originChannelID` int NOT NULL DEFAULT '-1',
  `reason` tinyint NOT NULL,
  `notifiedAt` bigint NOT NULL DEFAULT '0',
  `channelClearedAt` bigint NOT NULL DEFAULT '0',
  `loggedOutAt` bigint NOT NULL DEFAULT '0',
  `attempts` int NOT NULL DEFAULT '0',
  `lastAttemptAt` bigint NOT NULL DEFAULT '0',
  `lastError` varchar(255) NOT NULL DEFAULT '',
  `createdAt` bigint NOT NULL,
  `updatedAt` bigint NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_session_termination_character` (`characterID`),
  KEY `idx_session_termination_account` (`accountID`),
  KEY `idx_session_termination_pending` (`updatedAt`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
