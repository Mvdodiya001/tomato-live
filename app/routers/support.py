from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import get_current_user
from app.database import get_db
from app.models import User
from app.redis_client import get_redis
from app.schemas import SupportAskRequest, SupportAskResponse
from app.services.ai_support import answer_support_question

router = APIRouter(prefix="/api/support", tags=["AI Support"])


@router.post("/ask", response_model=SupportAskResponse)
async def support_ask(
    body: SupportAskRequest,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> SupportAskResponse:
    redis = await get_redis()
    result = await answer_support_question(
        db=db,
        redis=redis,
        user=user,
        question=body.question,
        order_id=body.order_id,
    )
    return SupportAskResponse(**result)
