use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::{client::{HttpRequest, HttpRequestBody, HttpResponse}, path::Path};
use rtdb_blob::{error::{Error, Result}};
use rtdb_store::{fork_upload::UploadFence};
use rtdb_unit_store::remote::{ForkAttachment, ForkPayload, ForkUploads, PublicationResult};
use serde::Deserialize;
use uuid::Uuid;
use url::Url;

use crate::retirement::BlobStorage;

const MAX_PAYLOAD_BLOCKS: u64 = 50_000;

#[async_trait::async_trait]
impl ForkUploads for BlobStorage {
    async fn begin(&self, _: &Path, attempt: Uuid, _: u64) -> Result<UploadFence> {
        Ok(UploadFence::AzureStaging(attempt))
    }

    async fn attach(&self, path: &Path, mut attachment: ForkAttachment<'_>, mut payload: ForkPayload) -> Result<PublicationResult> {
        let &UploadFence::AzureStaging(attempt) = attachment.fence() else { return Err(remote(path, "The upload is not an Azure staging attempt")); };
        if payload.length() == 0 { return Err(remote(path, "An Azure staged publication needs at least one payload byte")); }
        let size = payload.length().div_ceil(MAX_PAYLOAD_BLOCKS).max(8 << 20);
        let size = usize::try_from(size).map_err(|error| remote(path, error))?;
        let mut blocks = String::from("<BlockList>");
        for number in 0..MAX_PAYLOAD_BLOCKS {
            if payload.length() == 0 { break; }
            let part = payload.read_chunk(size).await.map_err(|error| remote(path, error))?;
            let id = block_id(attempt, number as u16);
            self.put_fork_block(path, &id, part).await?;
            append_block(&mut blocks, &id);
        }
        blocks.push_str("</BlockList>");
        attachment.arm().await.map_err(|error| remote(path, error))?;

        let mut url = self.blob_url(path)?;
        url.query_pairs_mut().append_pair("comp", "blocklist");
        let mut request = request(path, "PUT", &url, blocks.into())?;
        request.headers_mut().insert("content-type", "application/xml".parse().expect("static content type"));
        request.headers_mut().insert("if-none-match", "*".parse().expect("static precondition"));
        request.headers_mut().insert("x-ms-meta-rtdb_publication", attempt.to_string().parse().expect("UUID is a header value"));
        let response = self.request(path, request).await?;
        match response.status().as_u16() {
            201 => {
                let headers = response.headers();
                let header = |name| headers.get(name).and_then(|value| value.to_str().ok()).map(str::to_owned);
                Ok(PublicationResult::Published { version: header("x-ms-version-id"), etag: header("etag") })
            }
            412 => Ok(PublicationResult::Conflict),
            409 if azure_code(&response, "BlobAlreadyExists") => Ok(PublicationResult::Conflict),
            status => Err(remote(path, format_args!("Put Block List returned HTTP {status}"))),
        }
    }

    async fn cancel(&self, path: &Path, fence: &UploadFence) -> Result<()> {
        let attempt = match fence {
            // Closing the staging record fenced the block-list request. Uncommitted blocks may now expire.
            UploadFence::AzureStaging(_) => return Ok(()),
            UploadFence::AzureAttaching(attempt) => *attempt,
            UploadFence::Multipart(_) | UploadFence::GcsResumable(_) | UploadFence::GcsAttaching(_) | UploadFence::Local => return Err(remote(path, "The upload names another provider")),
        };
        let guard = block_id(attempt, 0);
        let Some(blocks) = self.fork_blocks(path).await? else { return Ok(()); };
        if !blocks.uncommitted_blocks.contains(&guard) { return Ok(()); }
        if blocks.may_delete_uncommitted(attempt) {
            let url = self.blob_url(path)?;
            let mut request = request(path, "DELETE", &url, HttpRequestBody::empty())?;
            // Delete an uncommitted name only. If a Put Block List committed first, the condition protects the blob.
            request.headers_mut().insert("if-none-match", "*".parse().expect("static precondition"));
            let response = self.request(path, request).await?;
            match response.status().as_u16() {
                202 | 412 => {}
                404 if azure_code(&response, "BlobNotFound") => {}
                status => return Err(remote(path, format_args!("Conditional uncommitted delete returned HTTP {status}"))),
            }
            if self.fork_blocks(path).await?.is_none_or(|blocks| !blocks.uncommitted_blocks.contains(&guard)) {
                return Ok(());
            }
        }
        // Azure can expire the uncommitted block. A subsequent provider observation must see it gone.
        Err(remote(path, "Azure still holds the uncommitted fork guard"))
    }
}

impl BlobStorage {
    async fn put_fork_block(&self, path: &Path, block: &str, bytes: Bytes) -> Result<()> {
        let mut url = self.blob_url(path)?;
        url.query_pairs_mut().append_pair("comp", "block").append_pair("blockid", block);
        let response = self.request(path, request(path, "PUT", &url, bytes.into())?).await?;
        match response.status().as_u16() {
            201 => Ok(()),
            status => Err(remote(path, format_args!("Put Block returned HTTP {status}"))),
        }
    }

    async fn fork_blocks(&self, path: &Path) -> Result<Option<BlockList>> {
        let mut url = self.blob_url(path)?;
        url.query_pairs_mut().append_pair("comp", "blocklist").append_pair("blocklisttype", "all");
        let response = self.request(path, request(path, "GET", &url, HttpRequestBody::empty())?).await?;
        match response.status().as_u16() {
            200 => {}
            404 if azure_code(&response, "BlobNotFound") => return Ok(None),
            status => return Err(remote(path, format_args!("Get Block List returned HTTP {status}"))),
        }
        let mut bytes = response.into_body().bytes_stream();
        let mut xml = Vec::new();
        // The service allows 100,000 uncommitted and 50,000 committed entries of at most 64 bytes per block ID.
        while let Some(chunk) = bytes.try_next().await.map_err(|error| remote(path, error))? {
            if xml.len().saturating_add(chunk.len()) > 32 << 20 {
                return Err(remote(path, "Azure's block-list response exceeded its protocol bound"));
            }
            xml.extend_from_slice(&chunk);
        }
        quick_xml::de::from_reader(xml.as_slice()).map(Some).map_err(|error| remote(path, error))
    }
}

fn request(path: &Path, method: &str, url: &Url, body: HttpRequestBody) -> Result<HttpRequest> {
    let length = body.content_length().to_string();
    let mut request = HttpRequest::new(body);
    *request.uri_mut() = url.as_str().parse().map_err(|error| remote(path, error))?;
    *request.method_mut() = method.parse().map_err(|error| remote(path, error))?;
    request.headers_mut().insert("content-length", length.parse().expect("numeric content length"));
    Ok(request)
}

fn azure_code(response: &HttpResponse, code: &str) -> bool {
    response.headers().get("x-ms-error-code").is_some_and(|value| value == code)
}

pub(super) fn block_id(attempt: Uuid, number: u16) -> String {
    // Thirty-two ASCII hex digits also match the ordinary Azure client's block ID length.
    let id = (attempt.as_u128() & !u128::from(u16::MAX)) | u128::from(number);
    STANDARD.encode(format!("{id:032x}"))
}

fn append_block(xml: &mut String, id: &str) {
    xml.push_str("<Uncommitted>");
    xml.push_str(id);
    xml.push_str("</Uncommitted>");
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct BlockList {
    committed_blocks: Blocks,
    uncommitted_blocks: Blocks,
}

impl BlockList {
    fn may_delete_uncommitted(&self, attempt: Uuid) -> bool {
        self.committed_blocks.blocks.is_empty() && self.uncommitted_blocks.blocks.iter().all(|block| {
            let Ok(bytes) = STANDARD.decode(&block.name) else { return false; };
            let Ok(hex) = std::str::from_utf8(&bytes) else { return false; };
            let Ok(number) = u128::from_str_radix(hex, 16) else { return false; };
            bytes.len() == 32 && (number >> 16) == (attempt.as_u128() >> 16)
        })
    }
}

#[derive(Deserialize)]
struct Blocks {
    #[serde(default, rename = "Block")]
    blocks: Vec<Block>,
}

impl Blocks {
    fn contains(&self, key: &str) -> bool { self.blocks.iter().any(|block| block.name == key) }
}

#[derive(Deserialize)]
struct Block {
    #[serde(rename = "Name")]
    name: String,
}

fn remote(path: &Path, message: impl std::fmt::Display) -> Error {
    Error::Remote { key: path.to_string(), message: message.to_string() }
}
