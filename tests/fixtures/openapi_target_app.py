"""Ephemeral FastAPI OpenAPI 3.x REST target server fixture for Milestone 1 integration tests."""

from __future__ import annotations

from typing import Any

from fastapi import FastAPI, HTTPException, status
from fastapi.openapi.utils import get_openapi
from pydantic import BaseModel, Field


class DepartmentIn(BaseModel):
    name: str
    country: str | None = None
    budget: float = 0.0
    manager_id: int | None = Field(
        default=None,
        json_schema_extra={
            "x-foreign-key": {"target_entity": "employees", "target_field": "id"}
        },
    )


class DepartmentOut(DepartmentIn):
    id: int = Field(
        json_schema_extra={"readOnly": True, "x-auto-number": True, "x-sequence": "dept_id_seq"}
    )
    dept_code: str = Field(
        json_schema_extra={
            "readOnly": True,
            "x-auto-number": True,
            "x-sequence": "dept_code_seq",
        }
    )


class DepartmentPatch(BaseModel):
    name: str | None = None
    country: str | None = None
    budget: float | None = None
    manager_id: int | None = None


class EmployeeIn(BaseModel):
    full_name: str
    email: str | None = None
    phone: str | None = None
    salary: float = 0.0
    hired_at: str | None = None
    department_id: int | None = Field(
        default=None,
        json_schema_extra={
            "x-foreign-key": {"target_entity": "departments", "target_field": "id"}
        },
    )


class EmployeeOut(EmployeeIn):
    id: int = Field(
        json_schema_extra={"readOnly": True, "x-auto-number": True, "x-sequence": "emp_id_seq"}
    )
    badge_number: str = Field(
        json_schema_extra={
            "readOnly": True,
            "x-auto-number": True,
            "x-sequence": "emp_badge_seq",
        }
    )


class EmployeePatch(BaseModel):
    full_name: str | None = None
    department_id: int | None = None


class TargetSystemState:
    """In-memory relational target state enforcing FKs, minted surrogate IDs, and sequences."""

    def __init__(self) -> None:
        self.dept_seq = 1000
        self.dept_code_seq = 0
        self.emp_seq = 5000
        self.emp_badge_seq = 0
        self.departments: dict[int, dict[str, Any]] = {}
        self.employees: dict[int, dict[str, Any]] = {}


def create_target_app() -> tuple[FastAPI, TargetSystemState]:
    """Create a FastAPI OpenAPI 3.x app simulating an enterprise SaaS/REST target."""
    app = FastAPI(title="GT-ADX Target Mock REST API", version="1.0.0")
    db = TargetSystemState()

    @app.get("/departments", response_model=list[DepartmentOut])
    async def list_departments() -> list[dict[str, Any]]:
        return list(db.departments.values())

    @app.post(
        "/departments",
        response_model=DepartmentOut,
        status_code=status.HTTP_201_CREATED,
    )
    async def create_department(body: DepartmentIn) -> dict[str, Any]:
        # Validation rule: reject negative budgets or forbidden names mid-batch.
        if body.budget < 0 or "FORBIDDEN" in body.name.upper():
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=f"ValidationRule(DepartmentPolicy): rejected department {body.name!r}",
            )
        if body.manager_id is not None and body.manager_id not in db.employees:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=f"Unknown manager_id={body.manager_id}",
            )
        db.dept_seq += 1
        db.dept_code_seq += 1
        rec = {
            "id": db.dept_seq,
            "dept_code": f"DEPT-{db.dept_code_seq:04d}",
            **body.model_dump(),
        }
        db.departments[db.dept_seq] = rec
        return rec

    @app.patch("/departments/{dept_id}", response_model=DepartmentOut)
    async def patch_department(dept_id: int, body: DepartmentPatch) -> dict[str, Any]:
        if dept_id not in db.departments:
            raise HTTPException(status_code=404, detail="Department not found")
        updates = body.model_dump(exclude_unset=True)
        if (
            "manager_id" in updates
            and updates["manager_id"] is not None
            and updates["manager_id"] not in db.employees
        ):
            raise HTTPException(
                status_code=422, detail=f"Unknown manager_id={updates['manager_id']}"
            )
        db.departments[dept_id].update(updates)
        return db.departments[dept_id]

    @app.delete("/departments/{dept_id}", status_code=status.HTTP_204_NO_CONTENT)
    async def delete_department(dept_id: int) -> None:
        if dept_id not in db.departments:
            raise HTTPException(status_code=404, detail="Department not found")
        for emp in db.employees.values():
            if emp.get("department_id") == dept_id:
                raise HTTPException(
                    status_code=409,
                    detail=f"FK violation: employee {emp['id']} still references dept {dept_id}",
                )
        del db.departments[dept_id]

    @app.get("/employees", response_model=list[EmployeeOut])
    async def list_employees() -> list[dict[str, Any]]:
        return list(db.employees.values())

    @app.post(
        "/employees",
        response_model=EmployeeOut,
        status_code=status.HTTP_201_CREATED,
    )
    async def create_employee(body: EmployeeIn) -> dict[str, Any]:
        if "INVALID" in body.full_name.upper():
            raise HTTPException(
                status_code=422,
                detail=f"ValidationRule(EmployeePolicy): invalid name {body.full_name!r}",
            )
        if body.department_id is not None and body.department_id not in db.departments:
            raise HTTPException(
                status_code=422,
                detail=f"Unknown department_id={body.department_id}",
            )
        db.emp_seq += 1
        db.emp_badge_seq += 1
        rec = {
            "id": db.emp_seq,
            "badge_number": f"EMP-{db.emp_badge_seq:04d}",
            **body.model_dump(),
        }
        db.employees[db.emp_seq] = rec
        return rec

    @app.patch("/employees/{emp_id}", response_model=EmployeeOut)
    async def patch_employee(emp_id: int, body: EmployeePatch) -> dict[str, Any]:
        if emp_id not in db.employees:
            raise HTTPException(status_code=404, detail="Employee not found")
        updates = body.model_dump(exclude_unset=True)
        if (
            "department_id" in updates
            and updates["department_id"] is not None
            and updates["department_id"] not in db.departments
        ):
            raise HTTPException(
                status_code=422, detail=f"Unknown department_id={updates['department_id']}"
            )
        db.employees[emp_id].update(updates)
        return db.employees[emp_id]

    @app.delete("/employees/{emp_id}", status_code=status.HTTP_204_NO_CONTENT)
    async def delete_employee(emp_id: int) -> None:
        if emp_id not in db.employees:
            raise HTTPException(status_code=404, detail="Employee not found")
        for dept in db.departments.values():
            if dept.get("manager_id") == emp_id:
                raise HTTPException(
                    status_code=409,
                    detail=f"FK violation: department {dept['id']} manager_id references {emp_id}",
                )
        del db.employees[emp_id]

    def custom_openapi() -> dict[str, Any]:
        if app.openapi_schema:
            return app.openapi_schema
        schema = get_openapi(
            title=app.title,
            version=app.version,
            routes=app.routes,
        )
        comp_schemas = schema.setdefault("components", {}).setdefault("schemas", {})
        if "DepartmentIn" in comp_schemas:
            comp_schemas["DepartmentIn"]["x-primary-key"] = "id"
            comp_schemas["DepartmentIn"]["x-natural-keys"] = ["name"]
            comp_schemas["DepartmentIn"]["x-side-effects"] = [
                {
                    "kind": "validation_rule",
                    "name": "DepartmentPolicy",
                    "blocking": True,
                    "severity": "high",
                    "description": "Rejects negative budget or FORBIDDEN department names",
                },
                {
                    "kind": "webhook",
                    "name": "DeptCreatedWebhook",
                    "blocking": False,
                    "severity": "medium",
                    "description": "Publishes external event on department creation",
                },
            ]
        if "EmployeeIn" in comp_schemas:
            comp_schemas["EmployeeIn"]["x-primary-key"] = "id"
            comp_schemas["EmployeeIn"]["x-natural-keys"] = ["email"]
            comp_schemas["EmployeeIn"]["x-side-effects"] = [
                {
                    "kind": "trigger",
                    "name": "AssignBadgeTrigger",
                    "blocking": False,
                    "severity": "medium",
                    "description": "Mints immutable EMP-XXXX badge_number sequence",
                }
            ]
        # These aliases explicitly select the output primary key.
        for route in ("/departments/{dept_id}", "/employees/{emp_id}"):
            for method in ("delete", "patch"):
                for parameter in schema["paths"][route][method]["parameters"]:
                    if parameter["in"] == "path":
                        parameter["x-primary-key"] = "id"
        app.openapi_schema = schema
        return schema

    app.openapi = custom_openapi  # type: ignore[method-assign]
    return app, db
