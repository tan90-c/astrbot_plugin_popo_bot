"""AstrBot POPO 平台适配器插件入口。"""

from astrbot.api.star import Context, Star


class PopoPlugin(Star):
    def __init__(self, context: Context):
        super().__init__(context)
        # 导入即通过 @register_platform_adapter 注册 popo 平台适配器。
        from .popo_adapter import PopoPlatformAdapter  # noqa: F401