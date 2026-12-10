alter table secrets add column if not exists label text not null default '';

update secrets set label = name where label = '';
