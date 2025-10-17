import os

from astrbot.api.event import filter, AstrMessageEvent, MessageEventResult
from astrbot.api.star import Context, Star, register
from astrbot.api import logger
from astrbot.api.message_components import Image
import httpx
import pathlib
import datetime  # 1. 导入 datetime
import asyncio  # 2. 导入 asyncio (仅用于锁)

try:
    # 优先使用 Python 3.11+ 的标准库
    import tomllib
except ImportError:
    # 否则使用第三方库
    try:
        import toml as tomllib
    except ImportError:
        logger.error("请安装 'toml' 库: pip install toml")
        tomllib = None

# 获取配置文件所在的目录
BASE_DIR = pathlib.Path(__file__).parent
CONFIG_PATH = BASE_DIR / "config.toml"
CACHE_DIR = BASE_DIR / "cache"  # 3. 定义缓存目录


class MyPlugin(Star):
    def __init__(self, context: Context):
        super().__init__(context)
        self.config = {}  # 初始化配置字典
        self.http_client = httpx.AsyncClient(timeout=20.0)  # 初始化异步 HTTP 客户端
        self.download_locks = {}  # 4. 保留锁，防止并发下载

    async def initialize(self):
        """异步插件初始化方法，加载配置。"""
        # 5. 确保缓存目录存在
        CACHE_DIR.mkdir(exist_ok=True)

        # 加载 TOML 配置
        if tomllib:
            try:
                with open(CONFIG_PATH, "rb") as f:
                    self.config = tomllib.load(f)
                    logger.info(f"从 {CONFIG_PATH} 加载配置成功。")
            except FileNotFoundError:
                logger.error(f"配置文件 {CONFIG_PATH} 未找到！")
            except Exception as e:
                logger.error(f"加载配置失败: {e}")
        else:
            logger.error("TOML 解析库未加载，无法读取配置。")

    async def terminate(self):
        """插件销毁方法，关闭HTTP客户端。"""
        await self.http_client.aclose()  # 关闭HTTP客户端
        # 6. 不再需要管理后台任务

    @filter.command("光遇任务")
    async def sky_daily_task(self, event: AstrMessageEvent):
        """获取光遇每日任务图片"""
        # 直接调用工具函数，并 yield 其返回结果
        yield await self._send_image_from_config(event, "sky_task_image")

    @filter.command("光遇季蜡")
    async def sky_season_candles(self, event: AstrMessageEvent):
        """获取光遇季节蜡烛位置图片"""
        yield await self._send_image_from_config(event, "sky_season_candles")

    @filter.command("光遇复刻")
    async def sky_replica_location(self, event: AstrMessageEvent):
        """获取光遇复刻先祖位置图片"""
        yield await self._send_image_from_config(event, "sky_replica_location")

    @filter.command("光遇大蜡烛")
    async def sky_big_candle(self, event: AstrMessageEvent):
        """获取光遇大蜡烛位置图片"""
        yield await self._send_image_from_config(event, "sky_big_candle")

    @filter.command("光遇魔法")
    async def sky_free_magic(self, event: AstrMessageEvent):
        """获取光遇免费魔法图片"""
        yield await self._send_image_from_config(event, "sky_free_magic")

    async def _send_image_from_config(self, event: AstrMessageEvent, config_key: str):
        """
        (懒加载方案)
        从配置[api]中读取URL，检查本地缓存后发送图片。
        如果缓存过期（非今天），则自动清理并下载新图。
        """
        image_url = self.config.get("api", {}).get(config_key)

        if not image_url:
            error_msg = f"未在 config.toml 中找到 [api].{config_key} 配置"
            logger.error(error_msg)
            return event.plain_result(f"获取图片失败：未配置 API 地址 ({config_key})。")

        try:
            # 7. 核心逻辑：根据 key 和 *今天* 的日期生成缓存路径
            today = datetime.date.today()
            today_str = today.isoformat()  # '2025-10-17'

            # 智能获取后缀
            file_ext = pathlib.Path(image_url).suffix or ".jpg"
            if not file_ext.startswith("."):
                file_ext = "." + file_ext

            cache_filename = f"{config_key}_{today_str}{file_ext}"
            cache_path = CACHE_DIR / cache_filename

            # 8. 检查 *今天* 的缓存是否存在
            if cache_path.exists():
                logger.info(f"正在从缓存发送图片: {cache_path}")
                # 关键：发送的是本地文件路径，而不是 URL
                return event.image_result(os.fspath(cache_path))

                # --- 缓存不存在 ---
            # 这是今天第一次请求，需要下载

            # 9. (可选但推荐) 触发“懒清理”
            # 在下载前，顺手把 *这个key* 的 *所有* 过期缓存删了
            logger.info(f"今日缓存 {cache_filename} 未找到。执行懒清理...")
            try:
                # 匹配 'sky_task_image_*.jpg'
                for old_file in CACHE_DIR.glob(f"{config_key}_*"):
                    if old_file.name != cache_filename:  # 不删除自己
                        old_file.unlink()
                        logger.info(f"已删除过期缓存: {old_file.name}")
            except Exception as e:
                logger.error(f"懒清理失败: {e}")

            # 10. 加锁，防止并发下载
            if config_key not in self.download_locks:
                self.download_locks[config_key] = asyncio.Lock()

            async with self.download_locks[config_key]:
                # 再次检查，防止在等锁时别的进程下好了
                if cache_path.exists():
                    logger.info(f"（锁后）正在从缓存发送图片: {cache_path}")
                    return event.image_result(os.fspath(cache_path))

                # 11. 下载图片
                logger.info(f"正在下载新图片: {image_url}")
                async with self.http_client.stream("GET", image_url) as response:
                    response.raise_for_status()

                    with open(cache_path, "wb") as f:
                        async for chunk in response.aiter_bytes():
                            f.write(chunk)

                logger.info(f"图片已成功缓存至: {cache_path}")

                # 12. 发送新下载的缓存文件
                return event.image_result(os.fspath(cache_path))

        except httpx.RequestError as e:
            logger.error(f"下载图片 {image_url} 失败: {e}")
            return event.plain_result(f"获取图片失败：网络请求错误 {e}")
        except Exception as e:
            logger.error(f"发送/缓存图片 {config_key} ({image_url}) 时发生未知错误: {e}")
            return event.plain_result("获取图片失败：发生内部错误。")