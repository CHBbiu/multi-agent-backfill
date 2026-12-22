"""Separate a scheduled job from the current backfill before updating counters."""
import re

import executor_policy


def scheduled_id(result):
    scheduled=result.get('scheduled_run_id')
    return scheduled.strip() if isinstance(scheduled,str) else ''


def classify_activity(req, result):
    """Keep the raw scheduled job identity separate from a targeted job."""
    if (req['phase'] not in ('execute','repair') or not (req.get('i_owner') or req.get('h_owner'))
            or req.get('range_batch') or result.get('ref') not in (None,req['ref'])
            or any(result.get(k) for k in ('runs','backfill_runs','change_id','repair_used',
                    'deployment_pending','modified_files','local_update','original_ref'))
            or executor_policy.credentials(result)):
        return result
    kind=result.get('activity')
    reason=str(result.get('reason') or '')
    # Some older H receipts carry the previous access_failure and scheduled
    # started flag, even when they explicitly exclude a new operation.
    legacy=not kind and req['source']=='rpa_H'
    if (result.get('started') is False and not result.get('run_id')
            and result.get('production_unchanged') is True and result.get('status') in ('wait','blocked')
            and (kind=='review_only' or legacy and '复核' in reason and '未重复' in reason
                 and '未再次打开浏览器' in reason and '未启动回补' in reason)):
        return dict(result,observation_only=True,activity='review_only')
    if (result.get('round_finished') is not True or result.get('status') not in ('completed','empty')
            or type(result.get('attempts')) is not int or result['attempts']!=0):
        return result
    scheduled=scheduled_id(result)
    run=result.get('run_id')
    if scheduled and run and scheduled!=run:
        return result
    job=scheduled or run
    if not isinstance(job,str) or not job.strip():
        return result
    explicit=(result.get('started') is False and (kind=='scheduled_recovery'
              or not kind and scheduled and result.get('scheduled_recovery') is True))
    historical=(legacy and ('原生产定时采集补齐' in reason or scheduled and '定时作业已补齐' in reason)
                and re.search('本单未再次(?:执行)?采集',reason))
    if not explicit and not historical:
        return result
    normalized=dict(result,activity='scheduled_recovery',observation_only=True,
                    reported_started=result.get('started'),started=False,scheduled_run_id=job)
    normalized.pop('run_id',None)
    return normalized
