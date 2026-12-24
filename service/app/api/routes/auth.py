from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, status
from fastapi.security import OAuth2PasswordRequestForm

from app.api.deps import DbSession
from app.core.security import create_access_token
from app.schemas.common import ErrorResponse, Token, UserCreate, UserOut
from app.services.users import UserExistsError, authenticate, create_user

router = APIRouter(prefix="/auth", tags=["Авторизация"])


@router.post(
    "/register",
    response_model=UserOut,
    status_code=status.HTTP_201_CREATED,
    summary="Зарегистрировать пользователя",
    responses={400: {"model": ErrorResponse, "description": "Пользователь уже существует"}},
)
def register(body: UserCreate, db: DbSession) -> UserOut:
    try:
        user = create_user(db, body.username, body.password)
    except UserExistsError:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "Пользователь с таким именем уже существует") from None
    return UserOut.model_validate(user)


@router.post(
    "/token",
    response_model=Token,
    summary="Получить JWT по логину и паролю",
    responses={401: {"model": ErrorResponse, "description": "Неверный логин или пароль"}},
)
def token(form: Annotated[OAuth2PasswordRequestForm, Depends()], db: DbSession) -> Token:
    user = authenticate(db, form.username, form.password)
    if user is None:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Неверный логин или пароль", headers={"WWW-Authenticate": "Bearer"})
    access_token, expires_in = create_access_token(user.username)
    return Token(access_token=access_token, expires_in=expires_in)
