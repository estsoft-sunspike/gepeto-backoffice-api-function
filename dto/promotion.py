from datetime import date
from pydantic import BaseModel

class CreatePromotionCodeRequest(BaseModel):
    name: str
    duration_days: int
    update_data: dict
    quantity: int 
    start_at: date
    end_at: date 


class SearchPromotionCodeRequest(BaseModel):
    name: str
