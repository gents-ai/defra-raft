//! Raft election campaigns (PreVote & RequestVote), leader bootstrap, and
//! graceful leadership transfer (`TimeoutNow`).

use crate::decisions::{
    term_action, vote_decision, MemberKind, Role, TermAction, VoteGrant, VoteState,
};
use crate::log::{cmp_nat, compare_log, is_quorum};

use super::{
    EntryPayload, ProposeError, RaftAction, RaftMessage, RaftNode, VoteReq, VoteResp,
};

impl RaftNode {
    pub(super) fn start_campaign(
        &mut self,
        pre_vote: bool,
        force: bool,
        actions: &mut Vec<RaftAction>,
    ) {
        if self.hard_state.current_term == u64::MAX {
            return;
        }
        if pre_vote {
            self.role = Role::PreCandidate;
            self.pre_votes_granted.clear();
            self.pre_votes_granted.insert(self.cfg.self_did.clone());
        } else {
            self.hard_state.current_term += 1;
            self.hard_state.voted_for = Some(self.cfg.self_did.clone());
            actions.push(RaftAction::PersistHardState(self.hard_state.clone()));
            self.role = Role::Candidate;
            self.election_elapsed = 0;
            self.votes_granted.clear();
            self.votes_granted.insert(self.cfg.self_did.clone());
        }
        actions.push(RaftAction::RedrawElectionTimeout);
        self.leader_fresh = false;
        self.set_leader(None, actions);

        let tally = if pre_vote { self.pre_votes_granted.len() } else { self.votes_granted.len() };
        if is_quorum(tally, self.conf.voters.len()) {
            if pre_vote {
                self.start_campaign(false, false, actions);
            } else {
                self.become_leader(actions);
            }
            return;
        }

        let req = VoteReq {
            term: if pre_vote { self.hard_state.current_term + 1 } else { self.hard_state.current_term },
            candidate_did: self.cfg.self_did.clone(),
            last_log_index: self.last_index(),
            last_log_term: self.last_term(),
            force: !pre_vote && force,
        };
        for peer in self.conf.voters.clone() {
            if peer == self.cfg.self_did {
                continue;
            }
            let msg = if pre_vote {
                RaftMessage::PreVoteReq(req.clone())
            } else {
                RaftMessage::RequestVoteReq(req.clone())
            };
            self.send(peer, msg, actions);
        }
    }

    pub(super) fn become_leader(&mut self, actions: &mut Vec<RaftAction>) {
        self.role = Role::Leader;
        self.heartbeat_elapsed = 0;
        self.election_elapsed = 0;
        self.check_quorum_elapsed = 0;
        self.quorum_acked.clear();
        self.quorum_acked.insert(self.cfg.self_did.clone());
        self.leader_fresh = true;
        self.set_leader(Some(self.cfg.self_did.clone()), actions);

        let next_idx = self.last_index().saturating_add(1);
        self.next_index.clear();
        self.match_index.clear();
        self.replicate_peers.clear();
        self.inflights.clear();
        self.snap_progress.clear();
        self.lead_transferee = None;
        self.lead_transferee_elapsed = 0;
        self.incoming_snap = None;
        for peer in self.conf.all_peers() {
            self.next_index.insert(peer.to_owned(), next_idx);
            self.match_index.insert(
                peer.to_owned(),
                if peer == self.cfg.self_did { self.last_index() } else { 0 },
            );
        }

        // Current-term Noop barrier (Ongaro §5.4.2 / §6.4).
        self.append_local_entry(EntryPayload::Noop, actions);
        self.maybe_advance_commit(actions);
        self.broadcast_append_entries(None, false, actions);
    }

    /// Gracefully transfer leadership to another up-to-date voter via `TimeoutNow`.
    pub fn transfer_leader(&mut self, target_did: &str) -> Result<Vec<RaftAction>, ProposeError> {
        self.require_leader()?;
        if self.conf.member_kind(target_did) != MemberKind::Voter || target_did == self.cfg.self_did {
            return Err(ProposeError::UnknownTransferTarget {
                target_did: target_did.to_owned(),
            });
        }
        let mut actions = Vec::new();
        self.lead_transferee = Some(target_did.to_owned());
        self.lead_transferee_elapsed = 0;
        if self.match_index(target_did) >= self.last_index() {
            self.send_timeout_now(target_did.to_owned(), &mut actions);
        } else {
            self.send_append_or_snapshot(target_did, None, false, &mut actions);
        }
        Ok(actions)
    }

    pub(super) fn handle_vote_req(
        &mut self,
        pre_vote: bool,
        req: VoteReq,
        actions: &mut Vec<RaftAction>,
    ) {
        let is_voter = self.conf.voters.is_empty()
            || self.conf.member_kind(&req.candidate_did) == MemberKind::Voter;
        let t_cmp = cmp_nat(req.term, self.hard_state.current_term);
        let l_cmp = compare_log(
            req.last_log_term,
            req.last_log_index,
            self.last_term(),
            self.last_index(),
        );
        let v_state = match self.hard_state.voted_for.as_deref() {
            None => VoteState::None,
            Some(v) if v == req.candidate_did => VoteState::SameCandidate,
            Some(_) => VoteState::OtherCandidate,
        };

        let (granted, resp_term) = if pre_vote {
            let verdict = vote_decision(t_cmp, v_state, l_cmp, true, self.leader_fresh, false);
            let ok = is_voter && verdict == VoteGrant::GrantPreVote;
            let term = if ok { req.term } else { self.hard_state.current_term.max(req.term) };
            (ok, term)
        } else if !is_voter {
            (false, self.hard_state.current_term)
        } else {
            let ok = match vote_decision(t_cmp, v_state, l_cmp, false, self.leader_fresh, req.force)
            {
                VoteGrant::GrantAndStepDown => {
                    self.step_down(req.term, Some(req.candidate_did.clone()), None, actions);
                    self.leader_fresh = false;
                    true
                }
                VoteGrant::StepDownReject => {
                    self.step_down(req.term, None, None, actions);
                    self.leader_fresh = false;
                    false
                }
                VoteGrant::Grant => {
                    if self.hard_state.voted_for.as_deref() != Some(req.candidate_did.as_str()) {
                        self.hard_state.voted_for = Some(req.candidate_did.clone());
                        actions.push(RaftAction::PersistHardState(self.hard_state.clone()));
                    }
                    self.election_elapsed = 0;
                    true
                }
                VoteGrant::Reject | VoteGrant::GrantPreVote => false,
            };
            (ok, self.hard_state.current_term)
        };

        let resp = VoteResp {
            term: resp_term,
            from_did: self.cfg.self_did.clone(),
            granted,
        };
        let msg = if pre_vote {
            RaftMessage::PreVoteResp(resp)
        } else {
            RaftMessage::RequestVoteResp(resp)
        };
        self.send(req.candidate_did, msg, actions);
    }

    pub(super) fn handle_pre_vote_resp(&mut self, resp: VoteResp, actions: &mut Vec<RaftAction>) {
        if self.role != Role::PreCandidate {
            return;
        }
        let is_voter = self.conf.member_kind(&resp.from_did) == MemberKind::Voter;
        if !resp.granted && resp.term > self.hard_state.current_term.saturating_add(1) && is_voter {
            self.step_down(resp.term, None, None, actions);
            return;
        }
        if resp.term == self.hard_state.current_term.saturating_add(1) && resp.granted && is_voter {
            self.pre_votes_granted.insert(resp.from_did);
            if is_quorum(self.pre_votes_granted.len(), self.conf.voters.len()) {
                self.start_campaign(false, false, actions);
            }
        }
    }

    pub(super) fn handle_request_vote_resp(
        &mut self,
        resp: VoteResp,
        actions: &mut Vec<RaftAction>,
    ) {
        match term_action(cmp_nat(resp.term, self.hard_state.current_term), self.role) {
            TermAction::StepDown => {
                self.step_down(resp.term, None, None, actions);
                self.leader_fresh = false;
            }
            TermAction::KeepRole
                if self.role == Role::Candidate
                    && resp.granted
                    && self.conf.member_kind(&resp.from_did) == MemberKind::Voter =>
            {
                self.votes_granted.insert(resp.from_did);
                if is_quorum(self.votes_granted.len(), self.conf.voters.len()) {
                    self.become_leader(actions);
                }
            }
            TermAction::KeepRole | TermAction::RejectStale => {}
        }
    }
}
