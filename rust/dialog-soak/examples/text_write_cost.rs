// The harness is native-only. On wasm the crate below is empty, so it has
// no `main` to require.
#![cfg_attr(target_arch = "wasm32", no_main)]
#![cfg(not(target_arch = "wasm32"))]

//! # Text write cost: edit batches as facts or as assets
//!
//! Replays a concurrent editing trace (`josephg/editing-traces`,
//! `concurrent_traces`) into Yrs documents, one per agent, and saves the
//! edits into Dialog replicas that sync through a shared remote. Prints one
//! JSON line of what it cost.
//!
//! ```sh
//! text_write_cost --trace clownschool.json.gz --variant asset --save pause:5
//! text_write_cost --trace friendsforever.json.gz --variant fact --save every:100 --replicas 2
//! ```
//!
//! ## What a replica saves
//!
//! Each agent of the trace types into a Yrs document of its own, opened
//! with a fresh session (Yrs client id). Before an agent applies a
//! transaction, its document receives every ancestor it has not seen, as
//! live edits from the other agents would arrive, so the patch positions
//! land where the trace typed them. A replica hosts one or more agents
//! (agent `a` on replica `a % replicas`).
//!
//! At each save, a replica writes one batch: the Yrs updates of every edit
//! its documents hold that it does not know to be saved, merged with
//! `merge_updates_v1`. That includes the edits seen live from other agents
//! that no batch this replica has read covers yet, so two replicas can save
//! the same edit; the run counts those bytes. A batch is a header followed
//! by the merged update:
//!
//! | Field          | Encoding                                         |
//! | -------------- | ------------------------------------------------ |
//! | magic          | `DTB`                                            |
//! | format version | `u8`, 1                                          |
//! | engine         | `u8`, 1 = Yrs update v1                          |
//! | kind           | `u8`, 0 = batch, 1 = snapshot                    |
//! | field hash     | 32 bytes, BLAKE3 of the entity and attribute     |
//! | edits covered  | varint runs: count, then (session, first seq, n) |
//!
//! Variants, same bytes in both:
//!
//! - `fact`: the batch is the value of a fact `(doc, text/batch, bytes)`
//!   under `Cardinality::Many`. A value too large to inline spills into a
//!   blob, as any large value does.
//! - `asset`: the batch is an [`Asset`]; one transaction asserts it and the
//!   fact `(doc, text/batch, asset:<hash>)`. A reader hydrates it with
//!   `Blob::from(entity).read(..)`.
//!
//! ## Save policy
//!
//! `pause:<s>`: save wherever the next transaction comes at least `s`
//! seconds later. `every:<n>`: every `n` transactions (for traces with no
//! timestamps). Either way a save is also forced once the unsaved edits
//! are `--max-age` seconds old (default 60, 0 off) or their updates reach
//! `--max-bytes` (default 16384, 0 off).
//!
//! ## A round
//!
//! At each save point every replica with unsaved edits commits one batch,
//! then each replica in turn pulls, reads the batches it has not read
//! (the reads the open text needs), and pushes. The remote's transfer
//! tally is attributed per round and per replica, split into tree nodes
//! (`archive.*`) and blobs (`blob.*`: assets, spilled values).
//!
//! After the trace: a final save, sync passes until every replica's stored
//! text is the trace's final text, a fresh replica opened cold and warm
//! over an 80 ms, 20 Mbps link, one compaction (a snapshot batch replacing
//! every batch, in one commit by replica 0), and the same figures again.

use std::collections::{HashMap, HashSet};
use std::io::Read as _;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result, bail, ensure};
use dialog_capability::Provider;
use dialog_common::Blake3Hash;
use dialog_common::helpers::entropy;
use dialog_corpus::{Asset, Cardinality, Entity, Fact, Instruction, Selector, Value};
use dialog_credentials::{Credential, SignerCredential};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::Peer;
use dialog_peer::helpers::{Meter, Metered, Seed, unique_name};
use dialog_remote_fs::FsAddress;
use dialog_remote_fs::simulation::{self, NetworkShape, Traffic, TransferTally};
use dialog_repository::{
    Blob, Branch, Download, Repository, RepositoryExt as _, SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal};
use futures_util::StreamExt as _;
use serde_json::{Value as Json, json};
use yrs::updates::decoder::Decode as _;
use yrs::{Doc, GetString as _, OffsetKind, Options, ReadTxn as _, StateVector, Text as _};
use yrs::{Transact as _, Update};

/// The fixed seed every identity of a run derives from.
const SEED: u64 = 0x7e47_e100_0000_0002;

/// The document every batch belongs to.
const DOC: &str = "doc:text-e1";

/// The attribute batches are recorded under.
const BATCH: &str = "text/batch";

/// The Yrs text every agent types into.
const FIELD: &str = "t";

/// The link a fresh replica opens over.
const LINK: &str = "latency=80ms,bandwidth=20mbps";

const FORMAT_VERSION: u8 = 1;
const ENGINE_YRS_V1: u8 = 1;
const KIND_BATCH: u8 = 0;
const KIND_SNAPSHOT: u8 = 1;

type Operator = Peer<VolatileSpace, dialog_peer::Session>;
type Client = Metered<Operator, Store>;

/// One transaction of the trace.
struct Txn {
    parents: Vec<usize>,
    agent: usize,
    /// Seconds since the epoch.
    time: i64,
    patches: Vec<(u32, u32, String)>,
}

struct Trace {
    agents: usize,
    end_content: String,
    txns: Vec<Txn>,
}

fn read_trace(path: &Path) -> Result<Trace> {
    let mut json = Vec::new();
    flate2::read::GzDecoder::new(std::fs::File::open(path)?)
        .read_to_end(&mut json)
        .with_context(|| format!("decompressing {}", path.display()))?;
    let document: Json = serde_json::from_slice(&json)?;
    let agents = document["numAgents"].as_u64().context("numAgents")? as usize;
    let end_content = document["endContent"]
        .as_str()
        .context("endContent")?
        .to_string();
    let mut txns = Vec::new();
    for txn in document["txns"].as_array().context("txns")? {
        let parents = txn["parents"]
            .as_array()
            .context("parents")?
            .iter()
            .map(|parent| parent.as_u64().map(|p| p as usize))
            .collect::<Option<Vec<_>>>()
            .context("a parent index")?;
        let mut patches = Vec::new();
        for patch in txn["patches"].as_array().context("patches")? {
            patches.push((
                patch[0].as_u64().context("pos")? as u32,
                patch[1].as_u64().context("del")? as u32,
                patch[2].as_str().context("ins")?.to_string(),
            ));
        }
        txns.push(Txn {
            parents,
            agent: txn["agent"].as_u64().context("agent")? as usize,
            time: parse_time(txn["time"].as_str().unwrap_or("1970-01-01T00:00:00"))?,
            patches,
        });
    }
    let outside_bmp = |text: &str| text.chars().any(|c| u32::from(c) > 0xFFFF);
    ensure!(
        !outside_bmp(&end_content)
            && !txns
                .iter()
                .any(|t| t.patches.iter().any(|(_, _, ins)| outside_bmp(ins))),
        "the trace holds characters outside the BMP, whose UTF-16 offsets differ"
    );
    Ok(Trace {
        agents,
        end_content,
        txns,
    })
}

/// Seconds since the epoch of `YYYY-MM-DDTHH:MM:SS...`, read as UTC (every
/// timestamp in the traces carries `+00:00`).
fn parse_time(stamp: &str) -> Result<i64> {
    let field = |range: Range<usize>| -> Result<i64> {
        Ok(stamp
            .get(range)
            .context("a short timestamp")?
            .parse::<i64>()?)
    };
    let (year, month, day) = (field(0..4)?, field(5..7)?, field(8..10)?);
    let (hour, minute, second) = (field(11..13)?, field(14..16)?, field(17..19)?);
    // Days from the civil date (Howard Hinnant's algorithm).
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Ok(days * 86_400 + hour * 3_600 + minute * 60 + second)
}

fn varint(mut value: u64, out: &mut Vec<u8>) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn read_varint(bytes: &[u8], at: &mut usize) -> Result<u64> {
    let mut value = 0u64;
    let mut shift = 0;
    loop {
        let byte = *bytes.get(*at).context("a truncated varint")?;
        *at += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
        shift += 7;
        ensure!(shift < 64, "an overlong varint");
    }
}

/// An edit's id: the session (the Yrs client id of the document that
/// typed it) and its sequence number within the session.
type EditId = (u64, u64);

/// A batch's header and update.
struct Batch {
    kind: u8,
    covered: Vec<EditId>,
    update: Vec<u8>,
}

fn field_hash() -> Blake3Hash {
    Blake3Hash::hash(format!("{DOC}\u{0}{BATCH}").as_bytes())
}

impl Batch {
    fn encode(&self) -> Vec<u8> {
        let mut out = b"DTB".to_vec();
        out.extend([FORMAT_VERSION, ENGINE_YRS_V1, self.kind]);
        out.extend_from_slice(field_hash().as_bytes());
        // Runs of consecutive sequence numbers per session.
        let mut ids = self.covered.clone();
        ids.sort_unstable();
        let mut runs: Vec<(u64, u64, u64)> = Vec::new();
        for (session, seq) in ids {
            match runs.last_mut() {
                Some((s, first, n)) if *s == session && *first + *n == seq => *n += 1,
                _ => runs.push((session, seq, 1)),
            }
        }
        varint(runs.len() as u64, &mut out);
        for (session, first, n) in runs {
            varint(session, &mut out);
            varint(first, &mut out);
            varint(n, &mut out);
        }
        out.extend_from_slice(&self.update);
        out
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        ensure!(bytes.starts_with(b"DTB"), "not a text batch");
        ensure!(bytes.len() >= 6 + 32, "a truncated header");
        ensure!(bytes[3] == FORMAT_VERSION, "format version {}", bytes[3]);
        ensure!(bytes[4] == ENGINE_YRS_V1, "engine {}", bytes[4]);
        let kind = bytes[5];
        ensure!(&bytes[6..38] == field_hash().as_bytes(), "another field");
        let mut at = 38;
        let runs = read_varint(bytes, &mut at)?;
        let mut covered = Vec::new();
        for _ in 0..runs {
            let session = read_varint(bytes, &mut at)?;
            let first = read_varint(bytes, &mut at)?;
            let n = read_varint(bytes, &mut at)?;
            covered.extend((first..first + n).map(|seq| (session, seq)));
        }
        Ok(Batch {
            kind,
            covered,
            update: bytes[at..].to_vec(),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Variant {
    Fact,
    Asset,
}

#[derive(Debug, Clone, Copy)]
enum Save {
    Every(usize),
    Pause(i64),
}

impl std::str::FromStr for Save {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        if let Some(n) = value.strip_prefix("every:") {
            return Ok(Save::Every(n.parse()?));
        }
        if let Some(s) = value.strip_prefix("pause:") {
            return Ok(Save::Pause(s.parse()?));
        }
        bail!("--save every:<n> or pause:<seconds>, not {value}")
    }
}

/// Every block and blob a replica's storage was handed. The distinct bytes
/// are what a content-addressed store holds; a repeated put is one whose
/// content the store already had.
#[derive(Clone, Default)]
struct Store {
    inner: Arc<Mutex<StoreTally>>,
}

#[derive(Default, Clone)]
struct StoreTally {
    seen: HashSet<Blake3Hash>,
    unique_bytes: u64,
    unique_blocks: u64,
    puts: u64,
    put_bytes: u64,
    repeated_puts: u64,
    repeated_bytes: u64,
    blobs: u64,
    blob_bytes: u64,
}

impl Store {
    fn put(&self, hash: Blake3Hash, length: u64, blob: bool) {
        let mut tally = self.inner.lock().expect("the store tally");
        tally.puts += 1;
        tally.put_bytes += length;
        if tally.seen.insert(hash) {
            tally.unique_blocks += 1;
            tally.unique_bytes += length;
            if blob {
                tally.blobs += 1;
                tally.blob_bytes += length;
            }
        } else {
            tally.repeated_puts += 1;
            tally.repeated_bytes += length;
        }
    }

    fn unique_bytes(&self) -> u64 {
        self.inner.lock().expect("the store tally").unique_bytes
    }

    fn report(&self) -> Json {
        let t = self.inner.lock().expect("the store tally");
        json!({
            "bytes": t.unique_bytes,
            "blocks": t.unique_blocks,
            "puts": t.puts,
            "put_bytes": t.put_bytes,
            "repeated_puts": t.repeated_puts,
            "repeated_bytes": t.repeated_bytes,
            "blobs": t.blobs,
            "blob_bytes": t.blob_bytes,
        })
    }
}

impl Meter for Store {
    fn wrote(&self, block: &[u8]) {
        self.put(Blake3Hash::hash(block), block.len() as u64, false);
    }

    fn read(&self, _block: &[u8]) {}

    fn imported_blob(&self, digest: &Blake3Hash, size: u64) {
        self.put(digest.clone(), size, true);
    }
}

/// The server space every replica syncs through, on a local directory
/// remote.
struct Site {
    seed: Seed,
    server: Repository<SignerCredential>,
    chain: dialog_ucan::UcanDelegation,
    vault: Did,
    address: FsAddress,
    run_dir: PathBuf,
}

impl Site {
    async fn open(vault_dir: &Path) -> Result<Self> {
        simulation::configure(None);
        simulation::reset_tally();
        let seed = Seed::new(SEED);
        let (operator, profile) = seed.session_with_peer().await;
        speculate_nothing(&operator).await;
        let server = profile
            .space(seed.name("text-server"))
            .create()
            .with_credential(seed.signer("text-server").await?)
            .perform(&operator)
            .await?;
        let chain = server
            .access()
            .claim(&server)
            .delegate(profile.did())
            .perform(&operator)
            .await?;
        profile
            .access()
            .save(chain.clone())
            .perform(&operator)
            .await?;
        let run_dir = vault_dir.join(unique_name("text-vault"));
        std::fs::create_dir_all(&run_dir)?;
        let location = Location::new(
            Directory::At(run_dir.to_string_lossy().into_owned()),
            "space",
        );
        let filesystem = FileSystem::open(&location).await?;
        server
            .did()
            .credential()
            .key("self")
            .save(Credential::Signer(server.credential().clone()))
            .perform(&filesystem)
            .await?;
        let address = FsAddress::new(location);
        let vault = Principal::did(&seed.signer("text-vault").await?);
        Ok(Self {
            seed,
            server,
            chain,
            vault,
            address,
            run_dir,
        })
    }

    /// A replica of its own (its own storage, repository and writer key)
    /// whose `main` tracks the server's `main`.
    async fn mount(&self, name: &str) -> Result<(Branch, Client)> {
        let (operator, profile) = self.seed.session_with_peer().await;
        profile
            .access()
            .save(self.chain.clone())
            .perform(&operator)
            .await?;
        speculate_nothing(&operator).await;
        let name = self.seed.name(name);
        let repo = profile
            .space(name.clone())
            .create()
            .with_credential(self.seed.signer(&name).await?)
            .perform(&operator)
            .await?;
        contact(&self.vault)
            .add_address(SiteAddress::Fs(self.address.clone()))
            .name("origin")
            .perform(&operator)
            .await?;
        let origin = contact("origin")
            .connect()
            .repository(self.server.did())
            .open()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let remote = origin.branch("main").open().perform(&operator).await?;
        branch.set_upstream(remote).perform(&operator).await?;
        Ok((branch, Metered::new(operator, Store::default())))
    }
}

impl Drop for Site {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.run_dir);
    }
}

/// No speculative prefetch: count what the operations need, not what a
/// prefetcher guesses.
async fn speculate_nothing(operator: &Operator) {
    let queue = Provider::<dialog_corpus::Speculation>::execute(operator, ()).await;
    queue.set_budget(dialog_corpus::FetchBudget::ZERO);
}

fn doc_entity() -> Result<Entity> {
    Ok(DOC.parse()?)
}

fn new_doc(client_id: u64) -> Doc {
    Doc::with_options(Options {
        client_id: yrs::block::ClientID::new(client_id),
        // The traces count positions in unicode scalar values, and hold
        // none outside the BMP (`read_trace` checks), so UTF-16 offsets
        // are the same numbers.
        offset_kind: OffsetKind::Utf16,
        ..Options::default()
    })
}

fn text_of(doc: &Doc) -> String {
    let text = doc.get_or_insert_text(FIELD);
    let txn = doc.transact();
    text.get_string(&txn)
}

fn apply_update(doc: &Doc, bytes: &[u8]) -> Result<()> {
    let update = Update::decode_v1(bytes).map_err(|e| anyhow::anyhow!("decode: {e}"))?;
    doc.transact_mut()
        .apply_update(update)
        .map_err(|e| anyhow::anyhow!("apply: {e}"))
}

/// The session an agent's document is opened with: a fresh random Yrs
/// client id in an editor, here derived from the seed so runs repeat.
fn session_of(agent: usize) -> u64 {
    let hash = Blake3Hash::hash(format!("{SEED}/session/{agent}").as_bytes());
    let mut id = [0u8; 8];
    id.copy_from_slice(&hash.as_bytes()[..8]);
    // Yjs keeps client ids within 53 bits.
    u64::from_le_bytes(id) & ((1 << 53) - 1)
}

/// The agents typing: one Yrs document each, and the edits of the trace.
struct Editors {
    docs: Vec<Doc>,
    /// `holds[agent][txn]`: the agent's document holds the transaction.
    holds: Vec<Vec<bool>>,
    /// Each transaction's Yrs update, once typed.
    updates: Vec<Vec<u8>>,
    ids: Vec<EditId>,
    by_id: HashMap<EditId, usize>,
}

impl Editors {
    fn new(trace: &Trace) -> Self {
        let mut next = vec![0u64; trace.agents];
        let ids: Vec<EditId> = trace
            .txns
            .iter()
            .map(|txn| {
                let seq = next[txn.agent];
                next[txn.agent] += 1;
                (session_of(txn.agent), seq)
            })
            .collect();
        let by_id = ids.iter().enumerate().map(|(i, id)| (*id, i)).collect();
        Editors {
            docs: (0..trace.agents).map(|a| new_doc(session_of(a))).collect(),
            holds: vec![vec![false; trace.txns.len()]; trace.agents],
            updates: vec![Vec::new(); trace.txns.len()],
            ids,
            by_id,
        }
    }

    /// Type transaction `index`: deliver the ancestors the agent has not
    /// seen (live edits from the others), then apply its patches. Returns
    /// every transaction the agent's document newly holds.
    fn type_txn(&mut self, trace: &Trace, index: usize) -> Result<Vec<usize>> {
        let txn = &trace.txns[index];
        let agent = txn.agent;
        let mut missing = Vec::new();
        let mut stack: Vec<usize> = txn.parents.clone();
        let mut queued = HashSet::new();
        while let Some(parent) = stack.pop() {
            if self.holds[agent][parent] || !queued.insert(parent) {
                continue;
            }
            missing.push(parent);
            stack.extend(trace.txns[parent].parents.iter().copied());
        }
        missing.sort_unstable();
        let doc = &self.docs[agent];
        for parent in &missing {
            apply_update(doc, &self.updates[*parent])?;
            self.holds[agent][*parent] = true;
        }
        let text = doc.get_or_insert_text(FIELD);
        let update = {
            let mut t = doc.transact_mut();
            for (pos, del, ins) in &txn.patches {
                if *del > 0 {
                    text.remove_range(&mut t, *pos, *del);
                }
                if !ins.is_empty() {
                    text.insert(&mut t, *pos, ins);
                }
            }
            t.encode_update_v1()
        };
        self.updates[index] = update;
        self.holds[agent][index] = true;
        missing.push(index);
        Ok(missing)
    }
}

/// A replica: its branch, the agents it hosts, what it has saved and read.
struct Replica {
    branch: Branch,
    client: Client,
    /// The text as its stored batches have it.
    stored: Doc,
    /// Edits a batch this replica wrote or read covers.
    known: HashSet<EditId>,
    /// Edits its documents hold that it does not know to be saved.
    pending: std::collections::BTreeSet<usize>,
    /// Batches read or written, by the hash of the fact's value.
    seen: HashSet<Blake3Hash>,
    /// Bytes each of its commits added to its store.
    commits: Vec<u64>,
}

/// Traffic split into tree nodes and blobs, up and down.
fn wire(tally: &TransferTally) -> Json {
    let up_nodes = tally.bytes(Traffic::ArchivePut) + tally.bytes(Traffic::ArchiveImport);
    let down_nodes = tally.bytes(Traffic::ArchiveGet);
    let up_blobs = tally.bytes(Traffic::BlobImport);
    let down_blobs = tally.bytes(Traffic::BlobRead);
    let (requests, _) = tally.total();
    json!({
        "bytes": up_nodes + down_nodes + up_blobs + down_blobs,
        "up": up_nodes + up_blobs,
        "down": down_nodes + down_blobs,
        "up_nodes": up_nodes,
        "down_nodes": down_nodes,
        "up_blobs": up_blobs,
        "down_blobs": down_blobs,
        "requests": requests,
    })
}

fn wire_bytes(tally: &TransferTally) -> u64 {
    tally.total().1
}

/// One batch as a transaction: the fact, or the asset and the fact naming
/// it.
async fn commit_batch(
    variant: Variant,
    replica: &Replica,
    bytes: Vec<u8>,
    retract: Vec<(Fact, Option<Asset>)>,
) -> Result<(Blake3Hash, Duration)> {
    let started = Instant::now();
    let (value, asset) = match variant {
        Variant::Fact => (Value::Bytes(bytes), None),
        Variant::Asset => {
            let asset = Asset::from(bytes);
            (Value::Entity(asset.entity()?), Some(asset))
        }
    };
    let key = Blake3Hash::hash(&value.to_bytes());
    let mut instructions = vec![Instruction::Assert(
        Fact {
            the: BATCH.parse()?,
            of: doc_entity()?,
            is: value,
        },
        Cardinality::Many,
    )];
    let mut retracted_assets = Vec::new();
    for (fact, asset) in retract {
        instructions.push(Instruction::Retract(fact));
        retracted_assets.extend(asset);
    }
    replica
        .branch
        .transact(|tx| {
            let mut tx = tx.integrate(instructions.clone().into_iter().collect());
            if let Some(asset) = &asset {
                tx = tx.assert(asset.clone());
            }
            for asset in &retracted_assets {
                tx = tx.retract(asset.clone());
            }
            async move { anyhow::Ok(tx) }
        })
        .perform(&replica.client)
        .await?;
    Ok((key, started.elapsed()))
}

/// A batch the branch holds: its fact, the asset it names (if any), and its
/// bytes.
struct Held {
    fact: Fact,
    asset: Option<Asset>,
    key: Blake3Hash,
}

/// Every batch fact on `branch`, reading the bytes of those not in `seen`.
async fn read_batches(
    branch: &Branch,
    client: &Client,
    seen: &HashSet<Blake3Hash>,
) -> Result<(Vec<Held>, Vec<Vec<u8>>)> {
    let rows = branch
        .claims()
        .select(Selector::new().the(BATCH.parse()?).of(doc_entity()?))
        .to_owned()
        .perform(client)
        .await?
        .collect::<Vec<_>>()
        .await;
    let mut held = Vec::new();
    let mut fresh = Vec::new();
    // Assets to hydrate: every one is read whole, concurrently, as an
    // editor opening the field would.
    let mut wanted = Vec::new();
    for row in rows {
        let row = row.map_err(|e| anyhow::anyhow!("{e}"))?;
        let fact = Fact {
            the: row.the.clone(),
            of: row.of.clone(),
            is: row.is.clone(),
        };
        let key = Blake3Hash::hash(&fact.is.to_bytes());
        let new = !seen.contains(&key);
        match &fact.is {
            Value::Bytes(bytes) if new => fresh.push(bytes.clone()),
            Value::Bytes(_) => {}
            Value::Entity(entity) => wanted.push((held.len(), entity.clone(), new)),
            other => bail!("a batch fact holds {other:?}"),
        }
        held.push(Held {
            fact,
            asset: None,
            key,
        });
    }
    let reads = wanted.iter().map(|(_, entity, _)| async move {
        let mut reader = Blob::from(entity.clone())
            .read(branch.into())
            .perform(client)
            .await
            .map_err(|e| anyhow::anyhow!("reading {entity}: {e}"))?;
        let mut bytes = Vec::new();
        while let Some(chunk) = reader.next().await? {
            bytes.extend(chunk);
        }
        anyhow::Ok(bytes)
    });
    let blobs = futures_util::future::try_join_all(reads).await?;
    for ((at, _, new), bytes) in wanted.into_iter().zip(blobs) {
        held[at].asset = Some(Asset::from(bytes.clone()));
        if new {
            fresh.push(bytes);
        }
    }
    Ok((held, fresh))
}

/// Apply batches read from storage to `replica`'s stored text.
fn absorb(replica: &mut Replica, editors: &Editors, batches: &[Vec<u8>]) -> Result<()> {
    for bytes in batches {
        let batch = Batch::decode(bytes)?;
        apply_update(&replica.stored, &batch.update)?;
        for id in batch.covered {
            if replica.known.insert(id)
                && let Some(index) = editors.by_id.get(&id)
            {
                replica.pending.remove(index);
            }
        }
    }
    Ok(())
}

/// Pull, read the new batches, push. Returns the traffic it caused.
async fn sync(replica: &mut Replica, editors: &Editors) -> Result<TransferTally> {
    let before = simulation::tally();
    replica
        .branch
        .pull(Download::MinimalRanges)
        .perform(&replica.client)
        .await?;
    let (held, fresh) = read_batches(&replica.branch, &replica.client, &replica.seen).await?;
    for h in &held {
        replica.seen.insert(h.key.clone());
    }
    absorb(replica, editors, &fresh)?;
    replica.branch.push().perform(&replica.client).await?;
    Ok(simulation::tally().since(&before))
}

/// What saves have written so far: per edit, how many batches carry it.
#[derive(Default)]
struct Duplicates {
    saved: Vec<u32>,
    edits: u64,
    bytes: u64,
}

/// Save `replica`'s pending edits as one batch.
async fn save(
    variant: Variant,
    replica: &mut Replica,
    editors: &Editors,
    duplicates: &mut Duplicates,
) -> Result<Option<(u64, Duration)>> {
    if replica.pending.is_empty() {
        return Ok(None);
    }
    let indices: Vec<usize> = replica.pending.iter().copied().collect();
    let updates: Vec<&[u8]> = indices
        .iter()
        .map(|i| editors.updates[*i].as_slice())
        .collect();
    let update = yrs::merge_updates_v1(updates).map_err(|e| anyhow::anyhow!("merge: {e}"))?;
    for index in &indices {
        if duplicates.saved[*index] > 0 {
            duplicates.edits += 1;
            duplicates.bytes += editors.updates[*index].len() as u64;
        }
        duplicates.saved[*index] += 1;
    }
    let batch = Batch {
        kind: KIND_BATCH,
        covered: indices.iter().map(|i| editors.ids[*i]).collect(),
        update,
    };
    let bytes = batch.encode();
    let size = bytes.len() as u64;
    let written = replica.client.meter().unique_bytes();
    let (key, elapsed) = commit_batch(variant, replica, bytes, Vec::new()).await?;
    replica
        .commits
        .push(replica.client.meter().unique_bytes() - written);
    replica.seen.insert(key);
    apply_update(&replica.stored, &batch.update)?;
    for id in batch.covered {
        replica.known.insert(id);
    }
    replica.pending.clear();
    Ok(Some((size, elapsed)))
}

/// Save points: the index after which every replica saves.
fn save_points(trace: &Trace, editors_sizes: &[usize], args: &Args) -> Vec<usize> {
    let mut points = Vec::new();
    let mut start_time = trace.txns.first().map_or(0, |t| t.time);
    let mut bytes = 0usize;
    let mut count = 0usize;
    for index in 0..trace.txns.len() {
        bytes += editors_sizes[index];
        count += 1;
        let last = index + 1 == trace.txns.len();
        let cut = last || {
            let next = &trace.txns[index + 1];
            let by_policy = match args.save {
                Save::Every(n) => count >= n,
                Save::Pause(s) => next.time - trace.txns[index].time >= s,
            };
            let by_age = args.max_age > 0 && next.time - start_time >= args.max_age;
            let by_bytes = args.max_bytes > 0 && bytes >= args.max_bytes;
            by_policy || by_age || by_bytes
        };
        if cut {
            points.push(index);
            bytes = 0;
            count = 0;
            if !last {
                start_time = trace.txns[index + 1].time;
            }
        }
    }
    points
}

fn quantiles(mut values: Vec<u64>) -> Json {
    values.sort_unstable();
    let total: u64 = values.iter().sum();
    json!({
        "count": values.len(),
        "total": total,
        "median": values.get(values.len() / 2),
        "max": values.last(),
    })
}

/// Open the text on a fresh replica over the shaped link: pull, read every
/// batch, build the text. Then again, warm, from what it now holds.
async fn open_fresh(site: &Site, name: &str, end_content: &str) -> Result<Json> {
    let (branch, client) = site.mount(name).await?;
    let shape = NetworkShape::parse(LINK).map_err(|e| anyhow::anyhow!(e))?;
    let mut opens = Vec::new();
    for pass in ["cold", "warm"] {
        simulation::configure(Some(shape));
        let before = simulation::tally();
        let started = tokio::time::Instant::now();
        let wall = Instant::now();
        branch
            .pull(Download::MinimalRanges)
            .perform(&client)
            .await?;
        let (_, batches) = read_batches(&branch, &client, &HashSet::new()).await?;
        let doc = new_doc(1);
        let mut parse = Duration::ZERO;
        for bytes in &batches {
            let at = Instant::now();
            apply_update(&doc, &Batch::decode(bytes)?.update)?;
            parse += at.elapsed();
        }
        let virtual_ms = started.elapsed().as_secs_f64() * 1e3;
        let wall_ms = wall.elapsed().as_secs_f64() * 1e3;
        simulation::configure(None);
        let moved = simulation::tally().since(&before);
        let text = text_of(&doc);
        ensure!(
            text == end_content,
            "a fresh replica ({pass}) reads {} chars, the trace ends with {}",
            text.chars().count(),
            end_content.chars().count()
        );
        opens.push((
            pass,
            json!({
                "wire": wire(&moved),
                "batches": batches.len(),
                "link_ms": virtual_ms,
                "wall_ms": wall_ms,
                "apply_ms": parse.as_secs_f64() * 1e3,
            }),
        ));
    }
    Ok(opens
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect::<serde_json::Map<_, _>>()
        .into())
}

async fn run(trace: &Trace, args: &Args) -> Result<Json> {
    let site = Site::open(&args.vault_dir).await?;
    let mut replicas = Vec::new();
    for r in 0..args.replicas {
        let (branch, client) = site.mount(&format!("text-replica-{r}")).await?;
        replicas.push(Replica {
            branch,
            client,
            stored: new_doc(1_000 + r as u64),
            known: HashSet::new(),
            pending: Default::default(),
            seen: HashSet::new(),
            commits: Vec::new(),
        });
    }
    let host = |agent: usize| agent % args.replicas;

    // Type the whole trace first to size each edit for the byte limit;
    // the replay below types it again into fresh documents.
    let sizes = {
        let mut editors = Editors::new(trace);
        for index in 0..trace.txns.len() {
            editors.type_txn(trace, index)?;
        }
        ensure!(
            editors
                .docs
                .iter()
                .any(|doc| text_of(doc) == trace.end_content)
                || {
                    // No single agent may hold everything; merge them.
                    let all = new_doc(1);
                    for update in &editors.updates {
                        apply_update(&all, update)?;
                    }
                    text_of(&all) == trace.end_content
                },
            "replaying the trace into Yrs does not give its final text"
        );
        editors.updates.iter().map(Vec::len).collect::<Vec<_>>()
    };
    let points = save_points(trace, &sizes, args);

    let mut editors = Editors::new(trace);
    let mut duplicates = Duplicates {
        saved: vec![0; trace.txns.len()],
        ..Default::default()
    };
    let mut rounds = Vec::new();
    let mut save_sizes = Vec::new();
    let mut save_times = Vec::new();
    let started_sync = simulation::tally();
    let mut next = 0;
    for (round, end) in points.iter().copied().enumerate() {
        for index in next..=end {
            let agent = trace.txns[index].agent;
            let replica = &mut replicas[host(agent)];
            for typed in editors.type_txn(trace, index)? {
                if !replica.known.contains(&editors.ids[typed]) {
                    replica.pending.insert(typed);
                }
            }
        }
        next = end + 1;
        let written_before: u64 = replicas
            .iter()
            .map(|r| r.client.meter().unique_bytes())
            .sum();
        let mut saves = 0;
        let mut saved_bytes = 0;
        for replica in &mut replicas {
            if let Some((size, elapsed)) =
                save(args.variant, replica, &editors, &mut duplicates).await?
            {
                saves += 1;
                saved_bytes += size;
                save_sizes.push(size);
                save_times.push(elapsed);
            }
        }
        let written_after_save: u64 = replicas
            .iter()
            .map(|r| r.client.meter().unique_bytes())
            .sum();
        // Commits are local; the round's traffic is its syncs.
        let before_sync = simulation::tally();
        for replica in &mut replicas {
            sync(replica, &editors).await?;
        }
        let traffic = simulation::tally().since(&before_sync);
        rounds.push(json!({
            "round": round,
            "end_txn": end,
            "saves": saves,
            "batch_bytes": saved_bytes,
            "written": written_after_save - written_before,
            "wire": wire(&traffic),
        }));
    }

    // A last pass of syncs so every replica holds every batch.
    let mut passes = 0;
    loop {
        let done = replicas
            .iter()
            .all(|r| text_of(&r.stored) == trace.end_content);
        if done || passes == 4 {
            break;
        }
        for replica in &mut replicas {
            sync(replica, &editors).await?;
        }
        passes += 1;
    }
    let sync_total = simulation::tally().since(&started_sync);
    let texts: Vec<bool> = replicas
        .iter()
        .map(|r| text_of(&r.stored) == trace.end_content)
        .collect();
    ensure!(
        texts.iter().all(|t| *t),
        "a replica does not end with the trace's final text: {texts:?}"
    );

    let per_replica: Vec<Json> = replicas
        .iter()
        .map(|r| {
            json!({
                "store": r.client.meter().report(),
                "commits": quantiles(r.commits.clone()),
            })
        })
        .collect();
    let written_total: u64 = replicas
        .iter()
        .map(|r| r.client.meter().unique_bytes())
        .sum();
    let commit_bytes: u64 = replicas.iter().flat_map(|r| r.commits.iter()).sum();
    let fresh = open_fresh(&site, "text-fresh", &trace.end_content).await?;

    // One compaction: replica 0 replaces every batch with a snapshot.
    let compaction = {
        let replica = &mut replicas[0];
        // Others pushed after replica 0's last pull: catch up first.
        sync(replica, &editors).await?;
        let (held, _) = read_batches(&replica.branch, &replica.client, &replica.seen).await?;
        let snapshot = Batch {
            kind: KIND_SNAPSHOT,
            covered: editors.ids.clone(),
            update: replica
                .stored
                .transact()
                .encode_state_as_update_v1(&StateVector::default()),
        };
        let bytes = snapshot.encode();
        let snapshot_bytes = bytes.len();
        let before_written = replica.client.meter().unique_bytes();
        let before = simulation::tally();
        let retract = held
            .into_iter()
            .map(|h| (h.fact, h.asset))
            .collect::<Vec<_>>();
        let retracted = retract.len();
        let (key, _) = commit_batch(args.variant, replica, bytes, retract).await?;
        replica.seen.insert(key);
        replica.branch.push().perform(&replica.client).await?;
        let written = replica.client.meter().unique_bytes() - before_written;
        for replica in replicas.iter_mut().skip(1) {
            sync(replica, &editors).await?;
        }
        let moved = simulation::tally().since(&before);
        for replica in &replicas {
            ensure!(
                text_of(&replica.stored) == trace.end_content,
                "a replica lost the text in compaction"
            );
        }
        let fresh = open_fresh(&site, "text-fresh-compacted", &trace.end_content).await?;
        json!({
            "snapshot_bytes": snapshot_bytes,
            "retracted": retracted,
            "written": written,
            "wire": wire(&moved),
            "fresh": fresh,
        })
    };

    let mut times: Vec<f64> = save_times.iter().map(|d| d.as_secs_f64() * 1e3).collect();
    times.sort_by(|a, b| a.total_cmp(b));
    Ok(json!({
        "rounds": rounds.len(),
        "per_round": rounds,
        "batches": quantiles(save_sizes),
        "commit_ms": {
            "median": times.get(times.len() / 2),
            "max": times.last(),
        },
        "written": {
            "bytes": written_total,
            "commit_bytes": commit_bytes,
            "per_replica": per_replica,
        },
        "sync": wire(&sync_total),
        "sync_bytes": wire_bytes(&sync_total),
        "duplicated": { "edits": duplicates.edits, "bytes": duplicates.bytes },
        "fresh": fresh,
        "compaction": compaction,
        "converged": true,
        "final_passes": passes,
    }))
}

struct Args {
    trace: PathBuf,
    variant: Variant,
    save: Save,
    replicas: usize,
    max_age: i64,
    max_bytes: usize,
    limit: Option<usize>,
    vault_dir: PathBuf,
}

fn args() -> Result<Args> {
    let mut trace = None;
    let mut variant = None;
    let mut save = None;
    let mut replicas = None;
    let mut max_age = 60;
    let mut max_bytes = 16_384;
    let mut limit = None;
    let mut vault_dir = std::env::temp_dir();
    let mut rest = std::env::args().skip(1);
    while let Some(arg) = rest.next() {
        let mut value = || rest.next().with_context(|| format!("{arg} needs a value"));
        match arg.as_str() {
            "--trace" => trace = Some(PathBuf::from(value()?)),
            "--variant" => {
                variant = Some(match value()?.as_str() {
                    "fact" => Variant::Fact,
                    "asset" => Variant::Asset,
                    other => bail!("--variant fact|asset, not {other}"),
                })
            }
            "--save" => save = Some(value()?.parse()?),
            "--replicas" => replicas = Some(value()?.parse()?),
            "--max-age" => max_age = value()?.parse()?,
            "--max-bytes" => max_bytes = value()?.parse()?,
            "--limit" => limit = Some(value()?.parse()?),
            "--vault-dir" => vault_dir = value()?.into(),
            other => bail!("unknown argument {other}"),
        }
    }
    Ok(Args {
        trace: trace.context("--trace <file.json.gz>")?,
        variant: variant.context("--variant fact|asset")?,
        save: save.context("--save every:<n>|pause:<s>")?,
        replicas: replicas.unwrap_or(0),
        max_age,
        max_bytes,
        limit,
        vault_dir,
    })
}

fn main() -> Result<()> {
    let _entropy = entropy::seed(SEED);
    let mut args = args()?;
    let mut trace = read_trace(&args.trace)?;
    if let Some(limit) = args.limit {
        // Every parent of a kept transaction is earlier, so the prefix is
        // a closed history; its final text is what the prefix types.
        trace.txns.truncate(limit);
        let mut editors = Editors::new(&trace);
        let all = new_doc(1);
        for index in 0..trace.txns.len() {
            editors.type_txn(&trace, index)?;
            apply_update(&all, &editors.updates[index])?;
        }
        trace.end_content = text_of(&all);
    }
    if args.replicas == 0 {
        args.replicas = trace.agents;
    }
    // Paused, so the shaped link's delays are virtual and exact.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()?;
    let started = Instant::now();
    let result = runtime.block_on(run(&trace, &args))?;
    let line = json!({
        "trace": args.trace.file_name().map(|n| n.to_string_lossy().into_owned()),
        "variant": format!("{:?}", args.variant).to_lowercase(),
        "save": format!("{:?}", args.save),
        "max_age": args.max_age,
        "max_bytes": args.max_bytes,
        "replicas": args.replicas,
        "agents": trace.agents,
        "txns": trace.txns.len(),
        "limit": args.limit,
        "end_chars": trace.end_content.chars().count(),
        "result": result,
        "wall_s": started.elapsed().as_secs_f64(),
    });
    println!("{line}");
    Ok(())
}
