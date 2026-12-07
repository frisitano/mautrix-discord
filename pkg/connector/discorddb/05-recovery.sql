-- v4 -> v5 (compatible with v1+): durable demand-forward cursor
CREATE TABLE discord_recovery (
 user_login_id TEXT NOT NULL,
 channel_id TEXT NOT NULL,
 anchor TEXT NOT NULL,
 dirty BOOLEAN NOT NULL DEFAULT true,
 revision BIGINT NOT NULL DEFAULT 0,
 PRIMARY KEY(user_login_id,channel_id)
);
