use std::num::NonZeroUsize;

use nanocode_subagents::{AgentId, MessagePriority, SubagentControl};
use serde_json::json;

use crate::{
    api::{counted, text_field},
    http::{Out, Request},
    platform::{Engine, Fault, identifier, parameter, parsed, reply},
    sessions::Host,
};

const SESSION_SCOPE: &str =
    "SELECT scope FROM nanocloud_session WHERE id = $1::text AND deleted_ms IS NULL";

fn refused(error: impl std::fmt::Display) -> Fault {
    Fault::Subagent(error.to_string())
}

fn agent_id(text: &str) -> Result<AgentId, Fault> {
    text.parse::<u64>()
        .map(AgentId::new)
        .map_err(|_| Fault::Bad("agent_id"))
}

impl Engine {
    async fn control(&self, host: &dyn Host, id: &str) -> Result<&SubagentControl, Fault> {
        identifier(id)?;
        let rows = self
            .query("nanocloud_session_scope", SESSION_SCOPE, &[id])
            .await?;
        let scope = rows
            .first()
            .and_then(|row| row.first().cloned().flatten())
            .ok_or(Fault::Missing)?;
        if host.leased(host.partition(&scope)).is_none() {
            return Err(Fault::Moved);
        }
        self.live_subagents(id)
            .ok_or(Fault::Conflict("session_idle"))
    }

    pub(crate) async fn subagents(
        &self,
        host: &dyn Host,
        id: &str,
        query: &str,
        out: &mut Out,
    ) -> Result<u16, Fault> {
        let rows = self.settings.page_rows as u64;
        let limit = counted(query, "limit", rows)?;
        if limit > rows {
            return Err(Fault::Bad("limit"));
        }
        let limit = usize::try_from(limit)
            .ok()
            .and_then(NonZeroUsize::new)
            .ok_or(Fault::Bad("limit"))?;
        let after = parameter(query, "after")
            .map(|after| agent_id(&after))
            .transpose()?;
        let control = self.control(host, id).await?;
        let (agents, next) = control
            .agents_page(id, after, limit)
            .await
            .map_err(refused)?;
        reply(
            out,
            &json!({ "session": id, "agents": serde_json::to_value(&agents).map_err(refused)?, "next": serde_json::to_value(next).map_err(refused)? }),
        )
    }

    pub(crate) async fn subagent(
        &self,
        host: &dyn Host,
        id: &str,
        agent: &str,
        out: &mut Out,
    ) -> Result<u16, Fault> {
        let wanted = agent_id(agent)?;
        let control = self.control(host, id).await?;
        let agents = control.agents(id).await.map_err(refused)?;
        let entry = agents
            .iter()
            .find(|entry| entry.agent_id == wanted)
            .ok_or(Fault::Missing)?;
        reply(out, &serde_json::to_value(entry).map_err(refused)?)
    }

    pub(crate) async fn steer_subagent(
        &self,
        host: &dyn Host,
        id: &str,
        agent: &str,
        action: &str,
        request: &Request<'_>,
        out: &mut Out,
    ) -> Result<u16, Fault> {
        let wanted = agent_id(agent)?;
        let answer = match action {
            "messages" => {
                let body = parsed(request.body)?;
                let message = text_field(&body, "message")?;
                if message.is_empty() {
                    return Err(Fault::Bad("message"));
                }
                let priority = match text_field(&body, "priority")? {
                    "" | "deferred" => MessagePriority::Deferred,
                    "urgent" => MessagePriority::Urgent,
                    _ => return Err(Fault::Bad("priority")),
                };
                let control = self.control(host, id).await?;
                let receipt = control
                    .send_user_message(id, wanted, priority, message)
                    .await
                    .map_err(refused)?;
                serde_json::to_value(&receipt).map_err(refused)?
            }
            "side_question" => {
                let body = parsed(request.body)?;
                let question = text_field(&body, "question")?;
                if question.is_empty() {
                    return Err(Fault::Bad("question"));
                }
                let control = self.control(host, id).await?;
                let answer = control
                    .side_question(id, wanted, question)
                    .await
                    .map_err(refused)?;
                json!({ "agent_id": serde_json::to_value(wanted).map_err(refused)?, "answer": answer.text() })
            }
            "interrupt" => {
                let control = self.control(host, id).await?;
                let agents = control.interrupt(id, wanted).await.map_err(refused)?;
                json!({ "agents": serde_json::to_value(&agents).map_err(refused)? })
            }
            "close" => {
                let control = self.control(host, id).await?;
                let agents = control.close(id, wanted).await.map_err(refused)?;
                json!({ "agents": serde_json::to_value(&agents).map_err(refused)? })
            }
            _ => return Err(Fault::Missing),
        };
        reply(out, &answer)
    }
}
