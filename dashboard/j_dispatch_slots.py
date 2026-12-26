"""Conservative slot policy for rpa_J.

J has no verified independent browser/output lanes yet.  Keep one explicit
exclusive slot so the dispatcher can explain the conflict instead of relying
on an absent source-specific module.  The policy can be widened later only
after a resource fingerprint and isolation test are available.
"""
import json

SOURCE = 'rpa_J'
SLOTS = (SOURCE,)


def reservations(db):
    marks = ','.join('?' for _ in SLOTS)
    return db.execute(
        f"""SELECT d.* FROM dispatch d LEFT JOIN gap g ON g.id=d.gap_id
        WHERE (g.source=? OR d.machine IN ({marks}))
          AND d.machine!='tracking:'||d.id""", (SOURCE, *SLOTS)).fetchall()


def peer_scope(peer, req, *, tracking=False):
    """J is exclusive until an explicit isolated route is verified."""
    if peer['machine'] not in (('tracking:' + peer['id'],) if tracking else SLOTS):
        return None
    return None


def peer_scope_decision(peer, req, *, tracking=False):
    return {
        'kind': 'same',
        'reason_code': 'j_exclusive_slot',
        'blocker_ref': peer['id'],
    }


def choose(db, req):
    busy = reservations(db)
    return SOURCE if not busy else None


def compatible(left, right):
    return False


def available(db, req):
    return not reservations(db)

