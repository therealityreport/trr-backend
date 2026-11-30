-- Post details and decoded file tags inherit the service-only payload table's grants.
alter table social.instagram_posts
  add column if not exists fb_play_count bigint check (fb_play_count >= 0);

alter table social.instagram_post_payloads
  add column if not exists post_details jsonb not null default '{}'::jsonb,
  add column if not exists file_metadata jsonb not null default '{}'::jsonb;
