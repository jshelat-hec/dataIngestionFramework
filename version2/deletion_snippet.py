%sql
-- Delete target rows whose primary key no longer exists in the source pkey snapshot.
-- Guard: proceed only if the pkey snapshot row count is within threshold_pct % of the target row count;
-- otherwise raise an error so the job task fails and nothing is deleted.
begin
  declare threshold_pct double default 5.0;  -- max allowed % difference in row counts
  declare tgt_cnt bigint;
  declare pkey_cnt bigint;
  declare pct_diff double;
  declare err_msg string;
  declare tgt_cnt_after bigint;  -- target row count after delete

  set tgt_cnt  = (select count(*) from prod_raw.sap.gho_dm_event);
  set pkey_cnt = (select count(*) from prod_raw.sap.gho_dm_event_pkey_data);
  set pct_diff = case when tgt_cnt = 0 then null
                      else abs(tgt_cnt - pkey_cnt) * 100.0 / tgt_cnt end;

  if pkey_cnt = 0 or pct_diff is null or pct_diff > threshold_pct then
    set err_msg = concat('Delete skipped: gho_dm_event=', tgt_cnt,
                         ', gho_dm_event_pkey_data=', pkey_cnt,
                         ', diff%=', coalesce(cast(round(pct_diff, 2) as string), 'n/a'),
                         ' (threshold ', threshold_pct, '%)');
    signal sqlstate '45000' set message_text = err_msg;
  end if;

  delete from prod_raw.sap.gho_dm_event as tgt
  where not exists (
    select 1
    from prod_raw.sap.gho_dm_event_pkey_data as p
    where p.MANDT = tgt.MANDT
      and p.EVENT_ID = tgt.EVENT_ID
  );

  set tgt_cnt_after = (select count(*) from prod_raw.sap.gho_dm_event);

  select tgt_cnt                 as gho_dm_event_row_count,
         pkey_cnt                as pkey_data_row_count,
         threshold_pct           as delete_threshold_pct,
         round(pct_diff, 2)      as diff_pct,
         tgt_cnt - tgt_cnt_after as rows_deleted,
         tgt_cnt_after           as gho_dm_event_row_count_after_delete;
end;
