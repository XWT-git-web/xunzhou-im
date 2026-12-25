"""Argon2-only writes with isolated legacy salted-MD5 verification."""

# 哈希算法库，用来兼容老的MD5密码
import hashlib
# 安全字符串比对，防止时序攻击
import hmac
# 正则，用来判断是不是老版本MD5哈希串
import re
# 数据类
from dataclasses import dataclass

# argon2 现代安全密码哈希
from argon2 import PasswordHasher
# argon2 校验时会抛出的各类异常
from argon2.exceptions import InvalidHashError, VerificationError, VerifyMismatchError
# 保密字符串类型，避免明文随便打印出来
from pydantic import SecretStr

# 正则：匹配32位十六进制，就是旧版MD5
_LEGACY_MD5 = re.compile(r"^[0-9a-fA-F]{32}$")


# 密码校验返回结果
@dataclass(frozen=True, slots=True)
class PasswordVerification:
    valid: bool  # 密码是否匹配成功
    upgraded_hash: str | None = None  # 如果是老算法，这里返回新argon2哈希，需要更新到数据库


# 密码管理器，统一处理密码哈希、校验、老MD5兼容
class PasswordManager:
    def __init__(
        self,
        *,  # 后面参数必须用关键字传参，防止传错顺序
        legacy_salt: SecretStr | None = None,  # 老MD5用的盐，没有就不兼容老密码
        hasher: PasswordHasher | None = None,  # 自定义argon2实例，不传就新建默认的
    ) -> None:
        self._legacy_salt = legacy_salt
        self._hasher = hasher or PasswordHasher()
        # 预生成一个假的argon2哈希，用于不存在用户时的模拟校验，对齐耗时
        self._dummy_hash = self._hasher.hash("xunzhou-dummy-verification-value")

    # 对明文密码做argon2哈希，新注册统一走这个
    def hash_password(self, password: str) -> str:
        # 禁止空密码
        if not password:
            raise ValueError("password must not be empty")
        return self._hasher.hash(password)

    # 核心校验方法：自动识别是argon2新密码还是MD5老密码
    def verify(self, stored_hash: str, password: str) -> PasswordVerification:
        # 判断：库里存的是argon2哈希
        if stored_hash.startswith("$argon2"):
            try:
                # 校验密码
                self._hasher.verify(stored_hash, password)
            except (InvalidHashError, VerificationError, VerifyMismatchError):
                # 哈希格式错 / 密码不对，返回校验失败
                return PasswordVerification(valid=False)
            # 校验成功，判断是否需要重哈希（参数过时了）
            upgraded = (
                self._hasher.hash(password)
                if self._hasher.check_needs_rehash(stored_hash)
                else None
            )
            return PasswordVerification(valid=True, upgraded_hash=upgraded)

        # 判断：是32位MD5并且配置了老盐，走兼容逻辑
        if _LEGACY_MD5.fullmatch(stored_hash) and self._legacy_salt is not None:
            # 拼接盐+密码，转字节
            legacy_value = (self._legacy_salt.get_secret_value() + password).encode()
            # 计算MD5
            candidate = hashlib.md5(legacy_value, usedforsecurity=False).hexdigest()
            # 安全比对，不能直接==，防时序攻击
            valid = hmac.compare_digest(candidate, stored_hash.lower())
            # 密码对了就生成argon2新哈希，上层业务去更新数据库
            return PasswordVerification(
                valid=valid,
                upgraded_hash=self._hasher.hash(password) if valid else None,
            )
        # 既不是argon2也不是合法MD5，直接失败
        return PasswordVerification(valid=False)

    # 假校验：账号不存在的时候调用，固定耗时，防止黑客枚举邮箱
    def consume_dummy_verification(self, password: str) -> None:
        """Keep the unknown-user path close to an Argon2 failure path."""
        try:
            # 拿假哈希去校验，一定会抛密码不匹配异常
            self._hasher.verify(self._dummy_hash, password)
        except VerifyMismatchError:
            # 异常接住，啥也不干，目的只是消耗时间
            pass