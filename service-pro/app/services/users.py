"""Пользователи: регистрация и проверка пароля."""

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.core.security import hash_password, verify_password
from app.db.models import User


class UserExistsError(ValueError):
    pass


def get_by_username(db: Session, username: str) -> User | None:
    return db.scalar(select(User).where(User.username == username))


def create_user(db: Session, username: str, password: str) -> User:
    if get_by_username(db, username) is not None:
        raise UserExistsError(username)
    is_admin = username in get_settings().admins
    user = User(username=username, password_hash=hash_password(password), is_admin=is_admin)
    db.add(user)
    db.commit()
    db.refresh(user)
    return user


def authenticate(db: Session, username: str, password: str) -> User | None:
    user = get_by_username(db, username)
    if user is None or not verify_password(password, user.password_hash):
        return None
    return user
