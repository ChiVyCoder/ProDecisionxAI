import os
import json
from contextlib import asynccontextmanager
# uvicorn main:app --reload --port 8000
import pyodbc
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from neo4j import GraphDatabase
import httpx
from pydantic import BaseModel, Field
from decimal import Decimal, ROUND_HALF_UP
import os
import psycopg

load_dotenv()

NEO4J_URI = os.getenv("NEO4J_URI")
NEO4J_USERNAME = os.getenv("NEO4J_USERNAME")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD")
NEO4J_DATABASE = os.getenv("NEO4J_DATABASE", "neo4j")
SUPABASE_DATABASE_URL = os.getenv("SUPABASE_DATABASE_URL")

LLM_API_URL = os.getenv("LLM_API_URL")
LLM_API_KEY = os.getenv("LLM_API_KEY")
LLM_MODEL = os.getenv("LLM_MODEL")

neo4j_driver = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global neo4j_driver

    required_values = {
        "SUPABASE_DATABASE_URL": SUPABASE_DATABASE_URL,
        "NEO4J_URI": NEO4J_URI,
        "NEO4J_USERNAME": NEO4J_USERNAME,
        "NEO4J_PASSWORD": NEO4J_PASSWORD,
    }

    missing = [name for name, value in required_values.items() if not value]
    if missing:
        raise RuntimeError(
            "Thiếu cấu hình trong .env: " + ", ".join(missing)
        )

    neo4j_driver = GraphDatabase.driver(
        NEO4J_URI,
        auth=(NEO4J_USERNAME, NEO4J_PASSWORD),
    )

    # Kiểm tra Aura khi khởi động API.
    neo4j_driver.verify_connectivity()

    yield

    neo4j_driver.close()


app = FastAPI(
    title="ProDecision XAI API",
    lifespan=lifespan,
)


@app.get("/health")
def check_connections():
    try:
        if not SUPABASE_DATABASE_URL:
            raise RuntimeError("Chưa cấu hình SUPABASE_DATABASE_URL.")

        with psycopg.connect(
            SUPABASE_DATABASE_URL,
            connect_timeout=5,
        ) as connection:
            with connection.cursor() as cursor:
                cursor.execute("SELECT 1")
                cursor.fetchone()

        neo4j_driver.verify_connectivity()

        return {
            "status": "ok",
            "supabase_postgres": "connected",
            "neo4j_aura": "connected",
        }

    except Exception as error:
        raise HTTPException(
            status_code=503,
            detail=f"Không kết nối được Supabase hoặc Neo4j: {error}",
        )


SYNC_SQL = """
SELECT
    BTRIM(cam.campaign_id) AS "CampaignID",
    cam.campaign_name AS "CampaignName",
    cam.target_position AS "TargetPosition",
    cam.status AS "Status",

    BTRIM(e.employee_id) AS "EmployeeID",
    e.full_name AS "FullName",
    e.department AS "Department",

    BTRIM(c.criterion_id) AS "CriterionID",
    c.criterion_name AS "CriterionName",
    c.category AS "Category",
    c.description AS "Description",

    cw.calculated_weight AS "CalculatedWeight",

    CASE
        WHEN c.category = 'Qualitative'
            THEN AVG(es.normalized_score)
        ELSE MAX(es.normalized_score)
            FILTER (WHERE es.evaluator_id IS NULL)
    END AS "NormalizedScore",

    AVG(es.raw_value) AS "RawValue",
    COUNT(DISTINCT es.evaluator_id) AS "EvaluatorCount",
    MAX(es.source_type) AS "SourceType",

    result.total_score AS "TotalScore",
    result.final_rank AS "FinalRank",
    result.calculated_at AS "CalculatedAt"

FROM public.evaluation_campaigns AS cam
INNER JOIN public.campaign_candidates AS cc
    ON cc.campaign_id = cam.campaign_id
INNER JOIN public.employees AS e
    ON e.employee_id = cc.employee_id
INNER JOIN public.campaign_results AS result
    ON result.campaign_id = cc.campaign_id
   AND result.employee_id = cc.employee_id
INNER JOIN public.campaign_criteria AS campaign_criterion
    ON campaign_criterion.campaign_id = cam.campaign_id
INNER JOIN public.criteria AS c
    ON c.criterion_id = campaign_criterion.criterion_id
LEFT JOIN public.campaign_weights AS cw
    ON cw.campaign_id = cam.campaign_id
   AND cw.criterion_id = c.criterion_id
LEFT JOIN public.employee_scores AS es
    ON es.campaign_id = cc.campaign_id
   AND es.employee_id = cc.employee_id
   AND es.criterion_id = c.criterion_id

WHERE cam.campaign_id = %s

GROUP BY
    cam.campaign_id,
    cam.campaign_name,
    cam.target_position,
    cam.status,
    e.employee_id,
    e.full_name,
    e.department,
    c.criterion_id,
    c.criterion_name,
    c.category,
    c.description,
    cw.calculated_weight,
    result.total_score,
    result.final_rank,
    result.calculated_at

ORDER BY e.full_name, c.criterion_id;
"""


UPSERT_GRAPH_CYPHER = """
UNWIND $rows AS row

MATCH (campaign:Campaign {id: row.campaignId})

MERGE (employee:Employee {id: row.employeeId})
SET employee.fullName = row.fullName,
    employee.department = row.department

MERGE (assessment:Assessment {id: row.assessmentId})
SET assessment.campaignId = row.campaignId,
    assessment.employeeId = row.employeeId,
    assessment.totalScore = row.totalScore,
    assessment.finalRank = row.finalRank,
    assessment.calculatedAt = row.calculatedAt

MERGE (campaign)-[:HAS_ASSESSMENT]->(assessment)
MERGE (assessment)-[:FOR_EMPLOYEE]->(employee)

MERGE (criterion:Criterion {id: row.criterionId})
SET criterion.name = row.criterionName,
    criterion.category = row.category,
    criterion.description = row.description

MERGE (score:CriterionScore {id: row.scoreId})
SET score.campaignId = row.campaignId,
    score.employeeId = row.employeeId,
    score.criterionId = row.criterionId,
    score.normalizedScore = row.normalizedScore,
    score.rawValue = row.rawValue,
    score.evaluatorCount = row.evaluatorCount,
    score.sourceType = row.sourceType

MERGE (assessment)-[:HAS_SCORE]->(score)
MERGE (score)-[:FOR_CRITERION]->(criterion)

MERGE (weight:CriterionWeight {id: row.weightId})
SET weight.campaignId = row.campaignId,
    weight.criterionId = row.criterionId,
    weight.value = row.weight

MERGE (campaign)-[:HAS_WEIGHT]->(weight)
MERGE (weight)-[:FOR_CRITERION]->(criterion)
"""


@app.post("/api/campaigns/{campaign_id}/sync")
def sync_campaign_to_neo4j(campaign_id: str):
    try:
        database_url = os.getenv("SUPABASE_DATABASE_URL")
        if not database_url:
            raise HTTPException(
                status_code=500,
                detail="Chưa cấu hình biến môi trường SUPABASE_DATABASE_URL.",
            )

        # Đọc dữ liệu xếp hạng mới nhất từ Supabase PostgreSQL.
        with psycopg.connect(
            database_url,
            connect_timeout=10,
        ) as connection:
            with connection.cursor() as cursor:
                cursor.execute(SYNC_SQL, (campaign_id.strip(),))

                column_names = [
                    column.name for column in cursor.description
                ]
                sql_rows = [
                    dict(zip(column_names, row))
                    for row in cursor.fetchall()
                ]

        if not sql_rows:
            raise HTTPException(
                status_code=404,
                detail=(
                    "Không tìm thấy kết quả xếp hạng cho đợt này. "
                    "Hãy tính xếp hạng trước khi đồng bộ."
                ),
            )

        # Các tiêu chí trong sql_rows là tiêu chí riêng của đợt,
        # do truy vấn lấy chúng từ campaign_criteria.
        criterion_ids = {
            row["CriterionID"]
            for row in sql_rows
        }

        if len(criterion_ids) < 2:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"Đợt này chỉ có {len(criterion_ids)} tiêu chí. "
                    "Cần ít nhất 2 tiêu chí để đồng bộ kết quả AHP."
                ),
            )

        weights = {}

        for row in sql_rows:
            if row["CalculatedWeight"] is None:
                raise HTTPException(
                    status_code=409,
                    detail=(
                        "Thiếu trọng số cho tiêu chí "
                        f"{row['CriterionName']}."
                    ),
                )

            weights[row["CriterionID"]] = float(
                row["CalculatedWeight"]
            )

        if set(weights) != criterion_ids:
            raise HTTPException(
                status_code=409,
                detail="Chưa có đủ trọng số AHP cho tất cả tiêu chí của đợt.",
            )

        if abs(sum(weights.values()) - 1.0) > 0.0001:
            raise HTTPException(
                status_code=409,
                detail="Tổng trọng số của đợt không bằng 1.",
            )

        graph_rows = []
        campaign = sql_rows[0]

        for row in sql_rows:
            if row["NormalizedScore"] is None:
                raise HTTPException(
                    status_code=409,
                    detail=(
                        f"Ứng viên {row['FullName']} thiếu điểm "
                        f"tiêu chí {row['CriterionName']}."
                    ),
                )

            campaign_id_clean = row["CampaignID"].strip()
            employee_id = row["EmployeeID"].strip()
            criterion_id = row["CriterionID"].strip()

            graph_rows.append({
                "campaignId": campaign_id_clean,
                "employeeId": employee_id,
                "fullName": row["FullName"],
                "department": row["Department"],
                "assessmentId": f"{campaign_id_clean}:{employee_id}",
                "totalScore": float(row["TotalScore"]),
                "finalRank": int(row["FinalRank"]),
                "calculatedAt": row["CalculatedAt"].isoformat(),

                "criterionId": criterion_id,
                "criterionName": row["CriterionName"],
                "category": row["Category"],
                "description": row["Description"],

                "scoreId": (
                    f"{campaign_id_clean}:{employee_id}:{criterion_id}"
                ),
                "normalizedScore": float(row["NormalizedScore"]),
                "rawValue": (
                    float(row["RawValue"])
                    if row["RawValue"] is not None
                    else None
                ),
                "evaluatorCount": int(row["EvaluatorCount"]),
                "sourceType": row["SourceType"],

                "weightId": f"{campaign_id_clean}:{criterion_id}",
                "weight": float(row["CalculatedWeight"]),
            })

        campaign_id_clean = campaign["CampaignID"].strip()

        # Chỉ ghi Neo4j sau khi dữ liệu từ Supabase đã qua kiểm tra.
        with neo4j_driver.session(database=NEO4J_DATABASE) as session:
            with session.begin_transaction() as transaction:
                transaction.run(
                    """
                    MATCH (c:Campaign {id: $campaignId})
                          -[:HAS_ASSESSMENT]->(a:Assessment)
                    DETACH DELETE a
                    """,
                    campaignId=campaign_id_clean,
                )

                transaction.run(
                    """
                    MATCH (c:Campaign {id: $campaignId})
                          -[:HAS_WEIGHT]->(w:CriterionWeight)
                    DETACH DELETE w
                    """,
                    campaignId=campaign_id_clean,
                )

                transaction.run(
                    """
                    MERGE (c:Campaign {id: $campaignId})
                    SET c.name = $name,
                        c.targetPosition = $targetPosition,
                        c.status = $status
                    """,
                    campaignId=campaign_id_clean,
                    name=campaign["CampaignName"],
                    targetPosition=campaign["TargetPosition"],
                    status=campaign["Status"],
                )

                transaction.run(
                    UPSERT_GRAPH_CYPHER,
                    rows=graph_rows,
                )

                transaction.commit()

        return {
            "status": "synced",
            "campaignId": campaign_id_clean,
            "candidateCount": len({
                row["EmployeeID"] for row in sql_rows
            }),
            "criterionCount": len(criterion_ids),
            "scoreRowsSynced": len(graph_rows),
        }

    except HTTPException:
        raise
    except Exception as error:
        raise HTTPException(
            status_code=500,
            detail=f"Đồng bộ thất bại: {error}",
        )

class ChatRequest(BaseModel):
    campaign_id: str = Field(min_length=1, max_length=10)
    question: str = Field(min_length=3, max_length=2000)
    employee_id: str | None = Field(default=None, max_length=10)


TARGET_EVIDENCE_QUERY = """
MATCH (campaign:Campaign {id: $campaignId})
      -[:HAS_ASSESSMENT]->
      (assessment:Assessment {employeeId: $employeeId})
MATCH (assessment)-[:FOR_EMPLOYEE]->(employee:Employee)

OPTIONAL MATCH (assessment)-[:HAS_SCORE]->
               (score:CriterionScore)-[:FOR_CRITERION]->
               (criterion:Criterion)
OPTIONAL MATCH (campaign)-[:HAS_WEIGHT]->
               (weight:CriterionWeight)-[:FOR_CRITERION]->
               (criterion)

WITH campaign, assessment, employee,
     collect(
         CASE
             WHEN criterion IS NULL THEN null
             ELSE {
                 criterionId: criterion.id,
                 criterionName: criterion.name,
                 category: criterion.category,
                 description: criterion.description,
                 normalizedScore: score.normalizedScore,
                 weight: weight.value,
                 rawValue: score.rawValue,
                 evaluatorCount: score.evaluatorCount,
                 sourceType: score.sourceType
             }
         END
     ) AS criteria

RETURN campaign.id AS campaignId,
       campaign.name AS campaignName,
       campaign.targetPosition AS targetPosition,
       assessment.employeeId AS employeeId,
       assessment.totalScore AS totalScore,
       assessment.finalRank AS finalRank,
       criteria
"""


CAMPAIGN_RANKING_QUERY = """
MATCH (campaign:Campaign {id: $campaignId})
      -[:HAS_ASSESSMENT]->
      (assessment:Assessment)
RETURN assessment.employeeId AS employeeId,
       assessment.totalScore AS totalScore,
       assessment.finalRank AS finalRank
ORDER BY assessment.finalRank
"""


SYSTEM_PROMPT = """
Bạn là trợ lý giải thích kết quả của ProDecision.

Chỉ dùng bằng chứng dữ liệu được cung cấp.
Không tự sửa điểm, trọng số, tổng điểm hoặc thứ hạng.
Khi so sánh hai ứng viên, dựa trên điểm đóng góp từng tiêu chí đã có.
Khi hỏi tiêu chí có trọng số cao nhất, so sánh các trọng số được cung cấp.
Khi hỏi số ứng viên, dùng candidateCount.
Nếu dữ liệu không đủ để kết luận, hãy nói rõ điều đó.
Không tự suy đoán phẩm chất hoặc lý do không có trong dữ liệu.
Trả lời bằng tiếng Việt, dễ hiểu, không dùng bảng Markdown.
"""

def get_neo4j_records(query: str, **parameters):
    records, _, _ = neo4j_driver.execute_query(
        query,
        parameters_=parameters,
        database_=NEO4J_DATABASE,
    )
    return [record.data() for record in records]


CAMPAIGN_QUERY = """
MATCH (campaign:Campaign {id: $campaignId})
RETURN campaign.id AS campaignId,
       campaign.name AS campaignName,
       campaign.targetPosition AS targetPosition,
       campaign.status AS status
"""


WEIGHTS_QUERY = """
MATCH (campaign:Campaign {id: $campaignId})
      -[:HAS_WEIGHT]->
      (weight:CriterionWeight)
      -[:FOR_CRITERION]->
      (criterion:Criterion)
RETURN criterion.id AS criterionId,
       criterion.name AS criterionName,
       criterion.category AS category,
       criterion.description AS description,
       weight.value AS weight
ORDER BY criterion.id
"""


ASSESSMENTS_QUERY = """
MATCH (campaign:Campaign {id: $campaignId})
      -[:HAS_ASSESSMENT]->
      (assessment:Assessment)
MATCH (assessment)-[:FOR_EMPLOYEE]->(employee:Employee)
MATCH (assessment)-[:HAS_SCORE]->
      (score:CriterionScore)-[:FOR_CRITERION]->
      (criterion:Criterion)
RETURN assessment.employeeId AS employeeId,
       employee.fullName AS fullName,
       assessment.totalScore AS totalScore,
       assessment.finalRank AS finalRank,
       criterion.id AS criterionId,
       criterion.name AS criterionName,
       score.normalizedScore AS normalizedScore,
       score.evaluatorCount AS evaluatorCount,
       score.sourceType AS sourceType
ORDER BY assessment.finalRank, criterion.id
"""


def rounded_decimal(value, places: int) -> Decimal:
    """
    Làm tròn nhất quán để số hiển thị và phép tính dùng cùng một độ chính xác.
    """
    quantum = Decimal("1").scaleb(-places)
    return Decimal(str(value)).quantize(
        quantum,
        rounding=ROUND_HALF_UP,
    )


def build_campaign_evidence(
    campaign_id: str,
    employee_id: str | None = None,
) -> dict:
    campaign_id = campaign_id.strip()

    campaign_records = get_neo4j_records(
        CAMPAIGN_QUERY,
        campaignId=campaign_id,
    )

    if not campaign_records:
        raise HTTPException(
            status_code=404,
            detail=(
                "Không tìm thấy đợt đánh giá trong Neo4j. "
                "Hãy kiểm tra mã đợt hoặc đồng bộ lại dữ liệu."
            ),
        )

    campaign = campaign_records[0]

    weight_rows = get_neo4j_records(
        WEIGHTS_QUERY,
        campaignId=campaign_id,
    )

    if len(weight_rows) < 2:
        raise HTTPException(
            status_code=409,
            detail=(
                f"Đợt này có {len(weight_rows)} trọng số. "
                "Cần ít nhất 2 tiêu chí; hãy tính AHP và đồng bộ lại."
            ),
        )

    weights_by_id = {}
    criterion_weights = []

    for row in weight_rows:
        if row["weight"] is None:
            raise HTTPException(
                status_code=409,
                detail=f"Tiêu chí {row['criterionName']} chưa có trọng số.",
            )

        criterion_id = str(row["criterionId"]).strip()
        weight_value = rounded_decimal(row["weight"], 8)

        weights_by_id[criterion_id] = {
            "criterionId": criterion_id,
            "criterionName": row["criterionName"],
            "category": row["category"],
            "description": row["description"],
            "weight": weight_value,
        }

        criterion_weights.append({
            "criterionId": criterion_id,
            "criterionName": row["criterionName"],
            "category": row["category"],
            "description": row["description"],
            "weight": float(weight_value),
        })

    # Tạo sau vòng lặp để tập có đủ mã tiêu chí.
    expected_criterion_ids = set(weights_by_id.keys())
    weight_total = sum(
        (item["weight"] for item in weights_by_id.values()),
        Decimal("0"),
    )

    if abs(weight_total - Decimal("1")) > Decimal("0.0001"):
        raise HTTPException(
            status_code=409,
            detail=f"Tổng trọng số của đợt không bằng 1: {weight_total}.",
        )

    score_rows = get_neo4j_records(
        ASSESSMENTS_QUERY,
        campaignId=campaign_id,
    )

    if not score_rows:
        raise HTTPException(
            status_code=404,
            detail=(
                "Đợt này chưa có kết quả xếp hạng hoặc chưa có dữ liệu điểm "
                "trong Neo4j. Hãy tính xếp hạng và đồng bộ lại."
            ),
        )

    assessments_by_id = {}

    for row in score_rows:
        current_employee_id = row["employeeId"]

        if current_employee_id not in assessments_by_id:
            assessments_by_id[current_employee_id] = {
                "employeeId": current_employee_id,
                "fullName": row["fullName"],
                "totalScore": float(
                    rounded_decimal(row["totalScore"], 6)
                ),
                "finalRank": int(row["finalRank"]),
                "criteria": [],
                "_criterionIds": set(),
            }

        assessment = assessments_by_id[current_employee_id]
        criterion_id = row["criterionId"]

        if criterion_id not in weights_by_id:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"Thiếu trọng số cho tiêu chí {row['criterionName']}. "
                    "Hãy đồng bộ lại dữ liệu."
                ),
            )

        if row["normalizedScore"] is None:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"Ứng viên {row['fullName']} thiếu điểm "
                    f"{row['criterionName']}."
                ),
            )

        score_value = rounded_decimal(row["normalizedScore"], 6)
        weight_value = weights_by_id[criterion_id]["weight"]
        contribution = (score_value * weight_value).quantize(
            Decimal("0.000001"),
            rounding=ROUND_HALF_UP,
        )

        assessment["criteria"].append({
            "criterionId": criterion_id,
            "criterionName": row["criterionName"],
            "normalizedScore": float(score_value),
            "weight": float(weight_value),
            "contribution": float(contribution),
            "evaluatorCount": int(row["evaluatorCount"] or 0),
            "sourceType": row["sourceType"],
        })

        assessment["_criterionIds"].add(criterion_id)

    assessments = list(assessments_by_id.values())

    for assessment in assessments:
        actual_criterion_ids = set(assessment["_criterionIds"])

        missing_ids = expected_criterion_ids - actual_criterion_ids
        extra_ids = actual_criterion_ids - expected_criterion_ids

        if missing_ids or extra_ids:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"Tiêu chí của ứng viên {assessment['fullName']} "
                    f"không khớp với đợt. "
                    f"Thiếu: {sorted(missing_ids)}; "
                    f"thừa: {sorted(extra_ids)}."
                ),
            )

        assessment["criteria"].sort(
            key=lambda item: item["criterionId"]
        )
        del assessment["_criterionIds"]

    assessments.sort(key=lambda item: item["finalRank"])

    focused_candidate = None

    if employee_id:
        normalized_employee_id = employee_id.strip()
        focused_candidate = next(
            (
                item for item in assessments
                if item["employeeId"] == normalized_employee_id
            ),
            None,
        )

        if focused_candidate is None:
            raise HTTPException(
                status_code=404,
                detail="Mã ứng viên không thuộc đợt đánh giá này.",
            )

    campaign_ranking = [
        {
            "employeeId": item["employeeId"],
            "fullName": item["fullName"],
            "totalScore": item["totalScore"],
            "finalRank": item["finalRank"],
        }
        for item in assessments
    ]

    return {
        "campaign": {
            "id": campaign["campaignId"],
            "name": campaign["campaignName"],
            "targetPosition": campaign["targetPosition"],
            "status": campaign["status"],
        },
        "candidateCount": len(assessments),
        "criterionWeights": criterion_weights,
        "assessments": assessments,
        "campaignRanking": campaign_ranking,
        "focusedCandidate": (
            {
                "employeeId": focused_candidate["employeeId"],
                "fullName": focused_candidate["fullName"],
                "totalScore": focused_candidate["totalScore"],
                "finalRank": focused_candidate["finalRank"],
            }
            if focused_candidate
            else None
        ),
        "calculation": (
            "Đóng góp tiêu chí = điểm chuẩn hóa × trọng số AHP. "
            "Tổng điểm ứng viên là tổng đóng góp của các tiêu chí được chọn cho đợt."
        ),
        "sources": [
            "CampaignResults",
            "EmployeeScores",
            "CampaignWeights",
            "Criteria",
        ],
    }


@app.post("/api/chat")
def chat(request: ChatRequest):
    if not LLM_API_URL or not LLM_API_KEY or not LLM_MODEL:
        raise HTTPException(
            status_code=500,
            detail="Thiếu cấu hình LLM trong file .env.",
        )

    evidence = build_campaign_evidence(
        campaign_id=request.campaign_id,
        employee_id=request.employee_id,
    )

    user_message = f"""
        Câu hỏi của người dùng:
        {request.question}

        BẰNG CHỨNG CỦA TOÀN ĐỢT ĐÁNH GIÁ:
        {json.dumps(evidence, ensure_ascii=False, indent=2)}

        Hãy trả lời câu hỏi chỉ từ bằng chứng trên.
        Với câu hỏi so sánh ứng viên, hãy nêu các tiêu chí mà phần đóng góp
        của hai người khác nhau rõ nhất.
    """

    try:
        with httpx.Client(timeout=45) as client:
            response = client.post(
                LLM_API_URL,
                headers={
                    "Authorization": f"Bearer {LLM_API_KEY}",
                    "Content-Type": "application/json",
                },
                json={
                    "model": LLM_MODEL,
                    "messages": [
                        {
                            "role": "system",
                            "content": SYSTEM_PROMPT,
                        },
                        {
                            "role": "user",
                            "content": user_message,
                        },
                    ],
                    "temperature": 0.2,
                    "max_tokens": 900,
                },
            )

            response.raise_for_status()
            result = response.json()

        answer = result["choices"][0]["message"]["content"]

        if not answer:
            raise ValueError("LLM trả về câu trả lời rỗng.")

        return {
            "answer": answer,
            "evidence": evidence,
        }

    except httpx.TimeoutException:
        raise HTTPException(
            status_code=504,
            detail="LLM phản hồi quá lâu. Vui lòng thử lại.",
        )
    except httpx.HTTPStatusError as error:
        raise HTTPException(
            status_code=502,
            detail=(
                "LLM từ chối yêu cầu. "
                f"Mã HTTP: {error.response.status_code}. "
                "Kiểm tra API key, tên model hoặc hạn mức."
            ),
        )
    except (KeyError, ValueError):
        raise HTTPException(
            status_code=502,
            detail="Phản hồi từ LLM sai định dạng.",
        )
    except httpx.RequestError:
        raise HTTPException(
            status_code=502,
            detail="Không kết nối được đến nhà cung cấp LLM.",
        )