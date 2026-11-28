use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use eyre::{eyre, OptionExt, WrapErr};
use parking_lot::RwLock;
use reqwest::{Client, StatusCode};
use reqwest_middleware::ClientWithMiddleware;
use reqwest_retry::{
    default_on_request_failure, default_on_request_success, policies::ExponentialBackoff, Jitter,
    RetryTransientMiddleware, Retryable,
};
use serde_json::json;
use tauri::AppHandle;
use tracing::instrument;

use crate::{
    config::ProxyMode,
    decrypt::decrypt,
    extensions::{AppHandleExt, EyreReportToMessage, SendWithTimeoutMsg},
    types::{ChapterInfo, Comic, GetFavoriteResult, SearchResult, UserProfile},
};

#[derive(Clone)]
pub struct ManhuaguiClient {
    app: AppHandle,
    api_client: Arc<RwLock<ClientWithMiddleware>>,
    img_client: Arc<RwLock<Client>>,
}

impl ManhuaguiClient {
    pub fn new(app: AppHandle) -> Self {
        let api_client = create_api_client(&app);
        let api_client = Arc::new(RwLock::new(api_client));

        let img_client = create_img_client(&app);
        let img_client = Arc::new(RwLock::new(img_client));

        Self {
            app,
            api_client,
            img_client,
        }
    }

    #[instrument(level = "error", skip_all)]
    pub fn reload_client(&self) {
        let api_client = create_api_client(&self.app);
        *self.api_client.write() = api_client;
        let img_client = create_img_client(&self.app);
        *self.img_client.write() = img_client;
    }

    #[instrument(level = "error", skip_all)]
    pub async fn login(&self, username: &str, password: &str) -> eyre::Result<String> {
        let params = json!({"action": "user_login"});
        let form = json!({
            "txtUserName": username,
            "txtPassword": password,
        });
        // 发送登录请求
        let request = self
            .api_client
            .read()
            .get("https://www.manhuagui.com/tools/submit_ajax.ashx")
            .query(&params)
            .form(&form);
        let http_resp = request.send_with_timeout_msg().await?;
        // 检查http响应状态码
        let status = http_resp.status();
        let headers = http_resp.headers().clone();
        let body = http_resp.text().await?;
        if status == StatusCode::FOUND {
            return Err(eyre!("cookie已过期或无效"));
        } else if status != StatusCode::OK {
            return Err(eyre!("预料之外的状态码({status}): {body}"));
        }
        // 获取resp header中的set-cookie字段
        let cookie = headers
            .get("set-cookie")
            .ok_or_eyre(format!("响应中没有set-cookie字段: {body}"))?
            .to_str()
            .wrap_err(format!("响应中的set-cookie字段不是utf-8字符串: {body}"))?
            .to_string();

        Ok(cookie)
    }

    #[instrument(level = "error", skip_all)]
    pub async fn get_user_profile(&self) -> eyre::Result<UserProfile> {
        let cookie = self.app.get_config().read().cookie.clone();
        // 发送获取用户信息请求
        let request = self
            .api_client
            .read()
            .get("https://www.manhuagui.com/user/center/index")
            .header("cookie", cookie);
        let http_resp = request.send_with_timeout_msg().await?;
        // 检查http响应状态码
        let status = http_resp.status();
        let body = http_resp.text().await?;
        if status == StatusCode::FOUND {
            return Err(eyre!("未登录、cookie已过期或cookie无效"));
        } else if status != StatusCode::OK {
            return Err(eyre!("预料之外的状态码({status}): {body}"));
        }

        let user_profile = UserProfile::from_html(&body).wrap_err("将body转换为UserProfile失败")?;
        Ok(user_profile)
    }

    #[instrument(
        level = "error",
        skip_all,
        fields(keyword = keyword, page_num = page_num)
    )]
    pub async fn search(&self, keyword: &str, page_num: i64) -> eyre::Result<SearchResult> {
        let url = format!("https://www.manhuagui.com/s/{keyword}_p{page_num}.html");
        let request = self.api_client.read().get(url);
        let http_resp = request.send_with_timeout_msg().await?;
        let status = http_resp.status();
        let body = http_resp.text().await?;
        if status != StatusCode::OK {
            return Err(eyre!("预料之外的状态码({status}): {body}"));
        }
        let search_result =
            SearchResult::from_html(&self.app, &body).wrap_err("将body转换为SearchResult失败")?;
        Ok(search_result)
    }

    #[instrument(level = "error", skip_all, fields(comic_id = id))]
    pub async fn get_comic(&self, id: i64) -> eyre::Result<Comic> {
        let request = self
            .api_client
            .read()
            .get(format!("https://www.manhuagui.com/comic/{id}/"));
        let http_resp = request.send_with_timeout_msg().await?;
        let status = http_resp.status();
        let body = http_resp.text().await?;
        if status != StatusCode::OK {
            return Err(eyre!("预料之外的状态码({status}): {body}"));
        }
        let comic = Comic::from_html(&self.app, &body).wrap_err("将body转换为Comic失败")?;

        Ok(comic)
    }

    #[instrument(
        level = "error",
        skip_all,
        fields(
            comic_id = chapter_info.comic_id,
            comic_title = chapter_info.comic_title,
            group_name = chapter_info.group_name,
            chapter_id = chapter_info.chapter_id
        )
    )]
    pub async fn get_img_urls(&self, chapter_info: &ChapterInfo) -> eyre::Result<Vec<String>> {
        let comic_id = chapter_info.comic_id;
        let chapter_id = chapter_info.chapter_id;

        let url = format!("https://www.manhuagui.com/comic/{comic_id}/{chapter_id}.html");
        let request = self.api_client.read().get(url);
        let http_resp = request.send_with_timeout_msg().await?;
        let status = http_resp.status();
        let body = http_resp.text().await?;
        if status != StatusCode::OK {
            return Err(eyre!("预料之外的状态码({status}): {body}"));
        }

        let decrypt_result = decrypt(&body).wrap_err("解密失败")?;

        let urls = decrypt_result
            .files
            .iter()
            .map(|file| format!("https://i.hamreus.com{}{file}", decrypt_result.path))
            .map(|url| url.trim_end_matches(".webp").to_string())
            .collect();

        Ok(urls)
    }

    #[instrument(level = "error", skip_all, fields(url = url))]
    pub async fn get_img_bytes(&self, url: &str) -> eyre::Result<Bytes> {
        let client = self.img_client.read().clone();
        download_image(&client, url).await
    }

    #[instrument(level = "error", skip_all, fields(page_num = page_num))]
    pub async fn get_favorite(&self, page_num: i64) -> eyre::Result<GetFavoriteResult> {
        let cookie = self.app.get_config().read().cookie.clone();
        // 发送获取收藏夹请求
        let url = format!("https://www.manhuagui.com/user/book/shelf/{page_num}");
        let request = self.api_client.read().get(url).header("cookie", cookie);
        let http_resp = request.send_with_timeout_msg().await?;
        // 检查http响应状态码
        let status = http_resp.status();
        let body = http_resp.text().await?;
        if status != StatusCode::OK {
            return Err(eyre!("预料之外的状态码({status}): {body}"));
        }
        // 解析html
        let get_favorite_result = GetFavoriteResult::from_html(&self.app, &body)
            .wrap_err("将body转换为GetFavoriteResult失败")?;
        Ok(get_favorite_result)
    }
}

async fn download_image(client: &Client, url: &str) -> eyre::Result<Bytes> {
    const MAX_RETRIES: u32 = 10;
    const MAX_DELAY: Duration = Duration::from_secs(5);
    let mut delay = Duration::from_millis(100);

    let mut retries = 0;

    loop {
        let response = client
            .get(url)
            .header("referer", "https://www.manhuagui.com/")
            .send()
            .await;

        let can_retry = retries < MAX_RETRIES;
        let error = match response {
            Ok(response) if response.status() == StatusCode::OK => match response.bytes().await {
                Ok(bytes) => return Ok(bytes),
                Err(error) if can_retry => eyre::Report::new(error),
                Err(error) => return Err(error.into()),
            },
            Ok(response) => {
                let status = response.status();
                if can_retry
                    && matches!(
                        default_on_request_success(&response),
                        Some(Retryable::Transient)
                    )
                {
                    eyre!("预料之外的状态码({status})")
                } else {
                    let body = response.text().await?;
                    return Err(eyre!("预料之外的状态码({status}): {body}"));
                }
            }
            Err(error) => {
                let error = reqwest_middleware::Error::Reqwest(error);
                if !can_retry
                    || !matches!(
                        default_on_request_failure(&error),
                        Some(Retryable::Transient)
                    )
                {
                    return Err(error.into());
                }
                eyre::Report::new(error)
            }
        };

        retries += 1;
        tracing::debug!(retry = retries, ?delay, %error, "重试下载图片");
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(MAX_DELAY);
    }
}

fn create_api_client(app: &AppHandle) -> ClientWithMiddleware {
    let retry_policy = ExponentialBackoff::builder()
        .base(1) // 指数为1，保证重试间隔为1秒不变
        .jitter(Jitter::Bounded) // 重试间隔在1秒左右波动
        .build_with_total_retry_duration(Duration::from_secs(5)); // 重试总时长为5秒

    let client = reqwest::ClientBuilder::new()
        .timeout(Duration::from_secs(3)) // 每个请求超过3秒就超时
        .redirect(reqwest::redirect::Policy::none())
        .set_proxy(app, "api_client")
        .build()
        .unwrap();

    reqwest_middleware::ClientBuilder::new(client)
        .with(RetryTransientMiddleware::new_with_policy(retry_policy))
        .build()
}

fn create_img_client(app: &AppHandle) -> Client {
    Client::builder()
        .set_proxy(app, "img_client")
        .build()
        .unwrap()
}

trait ClientBuilderExt {
    fn set_proxy(self, app: &AppHandle, client_name: &str) -> Self;
}

impl ClientBuilderExt for reqwest::ClientBuilder {
    fn set_proxy(self, app: &AppHandle, client_name: &str) -> reqwest::ClientBuilder {
        let proxy_mode = app.get_config().read().proxy_mode;
        match proxy_mode {
            ProxyMode::System => self,
            ProxyMode::NoProxy => self.no_proxy(),
            ProxyMode::Custom => {
                let config = app.get_config().inner().read();
                let proxy_host = &config.proxy_host;
                let proxy_port = &config.proxy_port;
                let proxy_url = format!("http://{proxy_host}:{proxy_port}");

                match reqwest::Proxy::all(&proxy_url).map_err(eyre::Report::from) {
                    Ok(proxy) => self.proxy(proxy),
                    Err(err) => {
                        let err_title = format!("{client_name}将`{proxy_url}`设为代理失败，将直连");
                        let message = err.to_message();
                        tracing::error!(err_title, message);
                        self.no_proxy()
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
        time::timeout,
    };

    #[tokio::test]
    async fn retries_when_image_body_is_truncated() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/image.jpg", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            for body in ["ab", "abc"] {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = BufReader::new(stream);
                let mut line = String::new();
                loop {
                    line.clear();
                    if stream.read_line(&mut line).await.unwrap() == 0 || line == "\r\n" {
                        break;
                    }
                }
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: 3\r\nConnection: close\r\n\r\n{body}"
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                stream.shutdown().await.unwrap();
            }
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let image = timeout(Duration::from_secs(3), download_image(&client, &url))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(image, Bytes::from_static(b"abc"));
        server.await.unwrap();
    }
}
