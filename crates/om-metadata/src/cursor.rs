use crate::{
    cas_json, get_json, position_after, cursor_key, CursorValue, Error, Position, Record, Result,
    Store,
};

impl Store {
    pub async fn get_cursor(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        sub: &str,
    ) -> Result<Record<CursorValue>> {
        get_json(self.raw.as_ref(), &cursor_key(tenant, ns, topic, sub)).await
    }

    pub async fn cas_advance(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        sub: &str,
        pos: Position,
    ) -> Result<()> {
        let key = cursor_key(tenant, ns, topic, sub);
        for _ in 0..16 {
            let (expect, next) = match get_json::<CursorValue>(self.raw.as_ref(), &key).await {
                Ok(rec) => {
                    if !position_after(&pos, &rec.value.mark_delete) {
                        return Ok(());
                    }
                    let mut next = rec.value;
                    next.mark_delete = pos.clone();
                    (rec.version, next)
                }
                Err(Error::NotFound) => (
                    0,
                    CursorValue {
                        mark_delete: pos.clone(),
                        individual_acks: vec![],
                    },
                ),
                Err(e) => return Err(e),
            };
            match cas_json(self.raw.as_ref(), &key, expect, &next).await {
                Ok(_) => return Ok(()),
                Err(Error::VersionConflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::VersionConflict)
    }

    pub async fn cas_advance_individual(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        sub: &str,
        pos: Position,
    ) -> Result<()> {
        let key = cursor_key(tenant, ns, topic, sub);
        for _ in 0..16 {
            let (expect, next) = match get_json::<CursorValue>(self.raw.as_ref(), &key).await {
                Ok(rec) => {
                    let mut next = rec.value;
                    if next
                        .individual_acks
                        .iter()
                        .any(|p| p.ledger_id == pos.ledger_id && p.entry_id == pos.entry_id)
                    {
                        return Ok(());
                    }
                    next.individual_acks.push(pos.clone());
                    next.mark_delete =
                        advance_past_contiguous(&next.mark_delete, &next.individual_acks);
                    (rec.version, next)
                }
                Err(Error::NotFound) => (
                    0,
                    CursorValue {
                        mark_delete: Position {
                            ledger_id: 0,
                            entry_id: -1,
                        },
                        individual_acks: vec![pos.clone()],
                    },
                ),
                Err(e) => return Err(e),
            };
            match cas_json(self.raw.as_ref(), &key, expect, &next).await {
                Ok(_) => return Ok(()),
                Err(Error::VersionConflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::VersionConflict)
    }
}

fn advance_past_contiguous(mark: &Position, acks: &[Position]) -> Position {
    let mut next = mark.clone();
    loop {
        let (want_l, want_e) = if next.entry_id < 0 {
            (next.ledger_id, 0)
        } else {
            (next.ledger_id, next.entry_id + 1)
        };
        if let Some(a) = acks
            .iter()
            .find(|a| a.ledger_id == want_l && a.entry_id == want_e)
        {
            next = a.clone();
            continue;
        }
        break;
    }
    next
}