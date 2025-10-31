from fastapi import FastAPI, UploadFile, File, HTTPException, Depends, BackgroundTasks, Query
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import (
    create_engine, Column, Integer, String, Boolean, Float,
    DateTime, ForeignKey, func
)
import uuid
from sqlalchemy.dialects.postgresql import UUID 
from sqlalchemy.types import TypeDecorator, CHAR
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, relationship, Session
from pydantic import BaseModel, validator, ValidationError
from typing import Optional, List, Dict, Any
from datetime import datetime
import pandas as pd
from io import BytesIO
import os
import re
import shutil
import logging

# -------------------------
# Basic logging
# -------------------------
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("upload-api")

# -------------------------
# Config
# -------------------------
DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./main.db")
UPLOAD_DIR = os.getenv("UPLOAD_DIR", "./uploads")

# ensure uploads directory exists
os.makedirs(UPLOAD_DIR, exist_ok=True)

# -------------------------
# Database config
# -------------------------
# SQLite: keep check_same_thread=False for multi-thread background tasks
engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False})
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)
Base = declarative_base()

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

class GUID(TypeDecorator):
    """Platform-independent GUID type."""
    impl = CHAR
    cache_ok = True

    def load_dialect_impl(self, dialect):
        if dialect.name == "postgresql":
            return dialect.type_descriptor(UUID(as_uuid=True))
        else:
            return dialect.type_descriptor(CHAR(36))

    def process_bind_param(self, value, dialect):
        if value is None:
            return None
        if not isinstance(value, uuid.UUID):
            value = uuid.UUID(str(value))
        return str(value)

    def process_result_value(self, value, dialect):
        if value is None:
            return None
        return uuid.UUID(value)

# -------------------------
# Models
# -------------------------
class DBVendor(Base):
    __tablename__ = "vendors"
    id = Column(GUID(), primary_key=True, default=uuid.uuid4, unique=True, nullable=False)
    vendor_id = Column(String, unique=True, index=True, nullable=False)  # external vendor code
    contract_id = Column(String, nullable=True)
    vendor_name = Column(String, nullable=True)
    gst_no = Column(String, nullable=True)
    pan_no = Column(String, nullable=True)
    kyc_status = Column(String, default="Unverified")
    first_created = Column(DateTime(timezone=True), server_default=func.now())
    last_updated = Column(DateTime(timezone=True), onupdate=func.now(), default=func.now())
    status = Column(Boolean, default=True)

    bank_detail = relationship("VendorBankDetail", back_populates="vendor", uselist=False, cascade="all, delete-orphan")
    contracts = relationship("ContractDetail", back_populates="vendor", cascade="all, delete-orphan")

class VendorBankDetail(Base):
    __tablename__ = "vendor_bank_details"
    id = Column(GUID(), primary_key=True, default=uuid.uuid4, unique=True, nullable=False)
    vendor_id = Column(String, ForeignKey("vendors.vendor_id", ondelete="CASCADE"), index=True)
    account_no = Column(String, nullable=True)
    ifsc = Column(String, nullable=True)
    account_type = Column(String, nullable=True)
    kyc_status = Column(String, default="Unverified")
    status = Column(Boolean, default=True)

    vendor = relationship("DBVendor", back_populates="bank_detail")

class DBEmployeeDetail(Base):
    __tablename__ = "employee_details"
    id = Column(GUID(), primary_key=True, default=uuid.uuid4, unique=True, nullable=False)
    employee_id = Column(String, unique=True, index=True, nullable=False)  # external employee code
    employee_name = Column(String, nullable=True)
    phone_no = Column(String, nullable=True)
    address = Column(String, nullable=True)
    department_name = Column(String, nullable=True)
    aadhar_no = Column(String, nullable=True)
    pan_no = Column(String, nullable=True)
    kyc_status = Column(String, default="Unverified")
    first_created = Column(DateTime(timezone=True), server_default=func.now())
    last_updated = Column(DateTime(timezone=True), onupdate=func.now(), default=func.now())
    status = Column(Boolean, default=True)

    bank_detail = relationship("EmployeeBankDetail", back_populates="employee", uselist=False, cascade="all, delete-orphan")
    payrolls = relationship("DBPAYROLL", back_populates="employee", cascade="all, delete-orphan")

class EmployeeBankDetail(Base):
    __tablename__ = "employee_bank_details"
    id = Column(GUID(), primary_key=True, default=uuid.uuid4, unique=True, nullable=False)
    employee_id = Column(String, ForeignKey("employee_details.employee_id", ondelete="CASCADE"), index=True)
    account_no = Column(String, nullable=True)
    ifsc = Column(String, nullable=True)
    account_type = Column(String, nullable=True)
    kyc_status = Column(String, default="Unverified")
    status = Column(Boolean, default=True)

    employee = relationship("DBEmployeeDetail", back_populates="bank_detail")

class ContractDetail(Base):
    __tablename__ = "contract_details"
    id = Column(GUID(), primary_key=True, default=uuid.uuid4, unique=True, nullable=False)
    contract_id = Column(String, unique=True, index=True, nullable=False)
    contract_name = Column(String, nullable=True)
    vendor_id = Column(String, ForeignKey("vendors.vendor_id", ondelete="CASCADE"), nullable=True)
    start_date = Column(DateTime, nullable=True)
    end_date = Column(DateTime, nullable=True)
    status = Column(Boolean, default=True)

    vendor = relationship("DBVendor", back_populates="contracts")

class DBPAYROLL(Base):
    __tablename__ = "payroll"
    id = Column(GUID(), primary_key=True, default=uuid.uuid4, unique=True, nullable=False)
    employee_id = Column(String, ForeignKey("employee_details.employee_id", ondelete="CASCADE"), index=True)
    employee_name = Column(String, nullable=True)
    salary = Column(Float, nullable=True)
    first_created = Column(DateTime(timezone=True), server_default=func.now())
    last_updated = Column(DateTime(timezone=True), onupdate=func.now(), default=func.now())
    status = Column(Boolean, default=True)

    employee = relationship("DBEmployeeDetail", back_populates="payrolls")

class UploadedFile(Base):
    __tablename__ = "uploaded_files"
    id = Column(Integer, primary_key=True, index=True, autoincrement=True)
    filename = Column(String, nullable=False)
    file_type = Column(String, nullable=True)
    filepath = Column(String, nullable=True)   # store path to file on disk
    uploaded_at = Column(DateTime(timezone=True), server_default=func.now())
    total_sheets = Column(Integer, default=0)
    status = Column(String, default="Uploaded")  # Uploaded | Processing | Processed | Failed
    summary = Column(String, nullable=True)  # optional JSON/text summary

Base.metadata.create_all(bind=engine)

# -------------------------
# Pydantic Schemas
# -------------------------
class BankDetailsSchema(BaseModel):
    account_no: Optional[str]
    ifsc: Optional[str]
    account_type: Optional[str]

class VendorSchema(BaseModel):
    vendor_id: str
    contract_id: Optional[str] = None
    vendor_name: Optional[str] = None
    gst_no: Optional[str] = None
    pan_no: Optional[str] = None
    bank_details: Optional[BankDetailsSchema] = None

    class Config:
        from_attributes = True

class EmployeeSchema(BaseModel):
    employee_id: str
    employee_name: Optional[str] = None
    phone_no: Optional[str] = None
    address: Optional[str] = None
    department_name: Optional[str] = None
    vendor_id: Optional[str] = None
    aadhar_no: Optional[str] = None
    pan_no: Optional[str] = None
    bank_details: Optional[BankDetailsSchema] = None

    class Config:
        from_attributes = True

# validators / upload-specific models
class EmployeeUploadModel(BaseModel):
    employee_id: str
    employee_name: Optional[str] = None
    phone_no: Optional[str] = None
    address: Optional[str] = None
    department_name: Optional[str] = None
    vendor_id: Optional[str] = None
    aadhar_no: Optional[str] = None
    pan_no: Optional[str] = None

    @validator("employee_id")
    def empid_not_empty(cls, v):
        if not v or str(v).strip() == "":
            raise ValueError("employee_id is required")
        return str(v).strip()

class VendorUploadModel(BaseModel):
    vendor_id: str
    contract_id: Optional[str] = None
    vendor_name: Optional[str] = None
    gst_no: Optional[str] = None
    pan_no: Optional[str] = None

    @validator("vendor_id")
    def vendorid_not_empty(cls, v):
        if not v or str(v).strip() == "":
            raise ValueError("vendor_id is required")
        return str(v).strip()

class PayrollUploadModel(BaseModel):
    employee_id: Optional[str] = None
    vendor_id: Optional[str] = None
    employee_name: Optional[str] = None
    salary: Optional[float] = None



# -------------------------
# Utility helpers
# -------------------------
def normalize_cols(cols: List[str]) -> Dict[str, str]:
    """
    Map normalized column key -> original column name.
    Normalized keys: lowercase + remove spaces, dots, underscores, special chars.
    """
    mapping = {}
    for c in cols:
        if c is None:
            continue
        k = re.sub(r'[^a-z0-9]', '', str(c).strip().lower())
        mapping[k] = c
    return mapping

def guess_sheet_type(df):
    norm_map = normalize_cols(df.columns)
    norm_cols = set(norm_map.keys())

    # Payroll detection
    if any(k in norm_cols for k in ["salary", "netsalary", "totaldeduction", "epfemployee12", "esiemployer325"]):
        return "payroll"

    # Employee detection
    if "employeeid" in norm_cols and any(k in norm_cols for k in ["aadharno", "aadhaarno", "panno", "departmentname", "contractid"]):
        return "employee"

    # Vendor detection
    if "vendorid" in norm_cols and any(k in norm_cols for k in ["vendorname", "gstno", "panno", "accountno", "ifsc"]):
        return "vendor"

    # Contract detection
    if "contractid" in norm_cols and any(k in norm_cols for k in ["startdate", "enddate"]):
        return "contract"

    return "unknown"

def map_row_by_keys(row: pd.Series, cols_map: Dict[str, str], desired_keys: Dict[str, List[str]]) -> Dict[str, Any]:
    """
    Given a pandas row, a normalized cols_map, and a desired_keys mapping:
    - desired_keys: {target_field: [possible_normalized_column_variants]}
    - return dict with target_field -> value (first matching variant)
    """
    out = {}
    for target, variants in desired_keys.items():
        value = None
        for v in variants:
            if v in cols_map:
                orig_col = cols_map[v]
                value = row.get(orig_col, None)
                if pd.isna(value):
                    value = None
                break
        out[target] = value
    return out

# mapping definitions (variants are normalized forms)
EMPLOYEE_KEY_DEFS = {
    "employee_id": ["employeeid", "empid", "employeeidnumber", "employeecode", "emp_code"],
    "employee_name": ["employeename", "name", "employee", "empname"],
    "phone_no": ["phoneno", "mobile", "mobile_no", "mobilephone"],
    "address": ["address", "addr"],
    "department_name": ["department", "departmentname", "dept"],
    "aadhar_no": ["aadhar", "aadharnumber", "aadharno"],
    "pan_no": ["pan", "panno", "pannumber"]
}

VENDOR_KEY_DEFS = {
    "vendor_id": ["vendorid", "vendor", "vendorcode", "vendid"],
    "contract_id": ["contractid", "contract", "contract_no"],
    "vendor_name": ["vendorname", "name", "vendor_name"],
    "gst_no": ["gst", "gstno", "gst_number"],
    "pan_no": ["pan", "panno"]
}

PAYROLL_KEY_DEFS = {
    "employee_id": ["employeeid", "empid"],
    "employee_name": ["employeename", "name"],
    "salary": ["salary", "pay", "amount"]
}

# -------------------------
# Core processing functions
# -------------------------
def process_file(filepath: str, uploaded_id: int, async_mode: bool = True):
    logger.info("Starting processing: %s (async=%s)", filepath, async_mode)
    db = SessionLocal()
    try:
        file_basename = os.path.basename(filepath)
        uploaded = db.query(UploadedFile).filter(UploadedFile.id == uploaded_id).first()
        if not uploaded:
            logger.error("UploadedFile metadata not found for id %s", uploaded_id)
            return

        uploaded.status = "Processing"
        db.commit()

        #  STEP 1: Reset all active records before reimport
        logger.info("Deactivating all existing records before import...")
        db.query(DBEmployeeDetail).update({DBEmployeeDetail.status: False})
        db.query(DBVendor).update({DBVendor.status: False})
        db.query(ContractDetail).update({ContractDetail.status: False})
        db.query(DBPAYROLL).update({DBPAYROLL.status: False})
        db.commit()
        logger.info("All existing records marked inactive.")

        summary = {"sheets": []}
        total_sheets = 0

        #  STEP 2: Proceed with normal file processing
        if file_basename.lower().endswith((".xls", ".xlsx", ".xlsm")):
            xls = pd.ExcelFile(filepath, engine="openpyxl")
            total_sheets = len(xls.sheet_names)
            for sheet_name in xls.sheet_names:
                try:
                    df = pd.read_excel(xls, sheet_name=sheet_name, engine="openpyxl")
                    df.columns = df.columns.map(lambda x: str(x).strip())  # normalize headers
                    df = df.loc[:, df.columns.notnull()]  # drop columns with None headers
                    df = df.loc[:, ~df.columns.str.match(r"^Unnamed", case=False, na=False)]  # drop 'Unnamed: n' cols
                    df = df.dropna(axis=1, how="all").dropna(axis=0, how="all")  # drop fully empty cols/rows
                    df = df.loc[:, (df != "").any(axis=0)]  # drop visually blank columns (Excel cells with "")
                except Exception as e:
                    logger.exception("Failed reading sheet %s: %s", sheet_name, e)
                    summary["sheets"].append({"sheet": sheet_name, "error": f"read_error: {str(e)}"})
                    continue

                if df.empty:
                    summary["sheets"].append({"sheet": sheet_name, "skipped": "empty"})
                    continue

                sheet_type = guess_sheet_type(df)
                logger.info(f"Detected sheet '{sheet_name}' as type '{sheet_type}' with columns: {list(df.columns)}")
                result = handle_sheet(df, sheet_type, db)
                result.update({"sheet": sheet_name, "type": sheet_type})
                summary["sheets"].append(result)

        elif file_basename.lower().endswith(".csv"):
            try:
                df = pd.read_csv(filepath)
            except Exception as e:
                logger.exception("Failed reading csv: %s", e)
                uploaded.status = f"Failed: csv_read_error"
                uploaded.summary = str({"error": str(e)})
                db.commit()
                return

            total_sheets = 1
            sheet_type = guess_sheet_type(df)
            logger.info(f"Detected CSV as type '{sheet_type}' with columns: {list(df.columns)}")
            result = handle_sheet(df, sheet_type, db)
            result.update({"sheet": os.path.basename(filepath), "type": sheet_type})
            summary["sheets"].append(result)

        else:
            uploaded.status = "Failed: unsupported_file_type"
            db.commit()
            return

        uploaded.total_sheets = total_sheets
        uploaded.status = "Processed"
        uploaded.summary = str(summary)
        db.commit()
        logger.info("Processing complete for %s", filepath)

    except Exception as e:
        logger.exception("Processing failed for %s: %s", filepath, e)
        if uploaded:
            uploaded.status = f"Failed: {str(e)}"
            uploaded.summary = str({"error": str(e)})
            db.commit()
    finally:
        db.close()

def update_record_status(db: Session, record_type: str, record_id: str):
    """
    Updates the status flag (True/False) for a single record.
    Uses employee_id/vendor_id/etc., which must be unique business keys.
    """
    if record_type == "employee":
        rec = db.query(DBEmployeeDetail).filter_by(employee_id=record_id).first()
        if rec:
            has_details = all([
                rec.employee_name,
                rec.department_name,
            ])
            rec.status = True if has_details else False
            rec.last_updated = datetime.utcnow()


    elif record_type == "vendor":
        rec = db.query(DBVendor).filter_by(vendor_id=record_id).first()
        if rec:
            has_details = all([
                rec.vendor_name,
                rec.gst_no,
                rec.pan_no
            ])
            rec.status = True if has_details else False
            rec.last_updated = datetime.utcnow()


    elif record_type == "contract":
        rec = db.query(ContractDetail).filter_by(contract_id=record_id).first()
        if rec:
            has_details = all([
                rec.contract_id,
                rec.vendor_id
            ])
            rec.status = True if has_details else False
            rec.last_updated = datetime.utcnow()


    elif record_type == "payroll":
        rec = db.query(DBPAYROLL).filter_by(employee_id=record_id).first()
        if rec:
            has_details = all([
                rec.employee_id,
                rec.salary
            ])
            rec.status = True if has_details else False
            rec.last_updated = datetime.utcnow()


    db.commit()

def handle_sheet(df, sheet_type, db):
    result = {"inserted": 0, "updated": 0, "errors": 0}

    try:
        if sheet_type == "employee":
            for _, row in df.iterrows():
                emp_id = str(row["Employee ID"]).strip()
                if not emp_id:
                    continue

                existing_emp = db.query(DBEmployeeDetail).filter_by(employee_id=emp_id).first()

                if existing_emp:
                    # Update existing employee
                    existing_emp.employee_name = row.get("Employee Name") or existing_emp.employee_name
                    existing_emp.phone_no = row.get("Phone No.") or existing_emp.phone_no
                    existing_emp.address = row.get("Address") or existing_emp.address
                    existing_emp.department_name = row.get("Department Name") or existing_emp.department_name
                    existing_emp.aadhar_no = row.get("Aadhar No.") or existing_emp.aadhar_no
                    existing_emp.pan_no = row.get("PAN No.") or existing_emp.pan_no
                    result["updated"] += 1
                else:
                    emp = DBEmployeeDetail(
                        employee_id=emp_id,
                        employee_name=row.get("Employee Name"),
                        phone_no=row.get("Phone No."),
                        address=row.get("Address"),
                        department_name=row.get("Department Name"),
                        aadhar_no=row.get("Aadhar No."),
                        pan_no=row.get("PAN No.")
                    )
                    db.add(emp)
                    result["inserted"] += 1
                update_record_status(db, "employee", emp_id)

                # Handle employee bank details
                existing_bank = db.query(EmployeeBankDetail).filter_by(employee_id=emp_id).first()
                if existing_bank:
                    existing_bank.account_no = row.get("Account No.") or existing_bank.account_no
                    existing_bank.ifsc = row.get("IFSC") or existing_bank.ifsc
                    existing_bank.account_type = row.get("Account Type") or existing_bank.account_type
                else:
                    bank = EmployeeBankDetail(
                        employee_id=emp_id,
                        account_no=row.get("Account No."),
                        ifsc=row.get("IFSC"),
                        account_type=row.get("Account Type")
                    )
                    db.add(bank)

        elif sheet_type == "vendor":
            for _, row in df.iterrows():
                vendor_id = str(row["Vendor ID"]).strip()
                if not vendor_id:
                    continue

                existing_vendor = db.query(DBVendor).filter_by(vendor_id=vendor_id).first()

                if existing_vendor:
                    existing_vendor.contract_id = row.get("Contract ID") or existing_vendor.contract_id
                    existing_vendor.vendor_name = row.get("Vendor Name") or existing_vendor.vendor_name
                    existing_vendor.gst_no = row.get("GST No.") or existing_vendor.gst_no
                    existing_vendor.pan_no = row.get("Pan No.") or existing_vendor.pan_no
                    result["updated"] += 1
                else:
                    ven = DBVendor(
                        vendor_id=vendor_id,
                        contract_id=row.get("Contract ID"),
                        vendor_name=row.get("Vendor Name"),
                        gst_no=row.get("GST No."),
                        pan_no=row.get("Pan No.")
                    )
                    db.add(ven)
                    result["inserted"] += 1

                update_record_status(db, "vendor", vendor_id)

                # Handle vendor bank details
                existing_bank = db.query(VendorBankDetail).filter_by(vendor_id=vendor_id).first()
                if existing_bank:
                    existing_bank.account_no = row.get("Account No.") or existing_bank.account_no
                    existing_bank.ifsc = row.get("IFSC") or existing_bank.ifsc
                    existing_bank.account_type = row.get("Account Type") or existing_bank.account_type
                else:
                    bank = VendorBankDetail(
                        vendor_id=vendor_id,
                        account_no=row.get("Account No."),
                        ifsc=row.get("IFSC"),
                        account_type=row.get("Account Type")
                    )
                    db.add(bank)

        elif sheet_type == "contract":
            for _, row in df.iterrows():
                contract_id = str(row["Contract ID"]).strip()
                if not contract_id:
                    continue

                existing_contract = db.query(ContractDetail).filter_by(contract_id=contract_id).first()
                if existing_contract:
                    existing_contract.vendor_id = row.get("Vendor ID") or existing_contract.vendor_id
                    existing_contract.start_date = pd.to_datetime(row.get("Start Date"), errors="coerce") or existing_contract.start_date
                    existing_contract.end_date = pd.to_datetime(row.get("End Date"), errors="coerce") or existing_contract.end_date
                    result["updated"] += 1
                else:
                    con = ContractDetail(
                        contract_id=contract_id,
                        vendor_id=row.get("Vendor ID"),
                        start_date=pd.to_datetime(row.get("Start Date"), errors="coerce"),
                        end_date=pd.to_datetime(row.get("End Date"), errors="coerce"),
                    )
                    db.add(con)
                    result["inserted"] += 1
                update_record_status(db, "contract", contract_id)

        elif sheet_type == "payroll":
            for _, row in df.iterrows():
                emp_id = str(row["Employee ID"]).strip()
                if not emp_id:
                    continue

                existing_pay = db.query(DBPAYROLL).filter_by(employee_id=emp_id).first()

                if existing_pay:
                    existing_pay.employee_name = row.get("Employee Name") or existing_pay.employee_name
                    existing_pay.salary = row.get("Salary") or existing_pay.salary
                    result["updated"] += 1
                else:
                    pay = DBPAYROLL(
                        employee_id=emp_id,
                        employee_name=row.get("Employee Name"),
                        salary=row.get("Salary"),
                    )
                    db.add(pay)
                    result["inserted"] += 1
                update_record_status(db, "payroll", emp_id)

        db.commit()

    except Exception as e:
        db.rollback()
        logger.exception(f"Error processing sheet {sheet_type}: {e}")
        result["errors"] += 1

    return result



# -------------------------
# FastAPI app + endpoints
# -------------------------
app = FastAPI(title="Compliance API", version="1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",
        "http://127.0.0.1:5173",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/")
def read_root():
    return {"message": "Welcome to the Compliance API"}

@app.post("/upload")
async def upload_file(
    background_tasks: BackgroundTasks,
    file: UploadFile = File(...),
    process_async: bool = Query(True, description="If true: process in background. If false: process synchronously before returning."),
    db: Session = Depends(get_db)
):
    """
    Accepts Excel (.xls, .xlsx, .xlsm) or CSV file.
    Saves file to disk, creates UploadedFile metadata, and processes (async or sync).
    Returns metadata and (if sync) processing summary.
    """
    if not file:
        raise HTTPException(status_code=400, detail="No file uploaded")

    contents = await file.read()
    if not contents:
        raise HTTPException(status_code=400, detail="Empty file")

    fname = file.filename
    safe_name = f"{int(datetime.utcnow().timestamp())}_{fname}"
    saved_path = os.path.join(UPLOAD_DIR, safe_name)

    # save to disk (atomic)
    try:
        with open(saved_path, "wb") as f:
            f.write(contents)
    except Exception as e:
        logger.exception("Failed to save uploaded file: %s", e)
        raise HTTPException(status_code=500, detail="Failed to save file")

    # create metadata row
    uploaded = UploadedFile(
        filename=fname,
        file_type=file.content_type,
        filepath=saved_path,
        status="Uploaded"
    )
    db.add(uploaded)
    db.commit()
    db.refresh(uploaded)

    # process
    if process_async:
        background_tasks.add_task(process_file, saved_path, uploaded.id, True)
        return JSONResponse({"message": "File uploaded and accepted for background processing", "uploaded_id": uploaded.id})
    else:
        # synchronous processing: run now (will block)
        process_file(saved_path, uploaded.id, False)
        # refresh uploaded row
        db.refresh(uploaded)
        # attempt to return parsed summary if present
        summary = uploaded.summary or "No summary captured"
        return JSONResponse({"message": "File processed synchronously", "uploaded_id": uploaded.id, "summary": summary})

@app.get("/upload/{upload_id}")
def get_upload_status(upload_id: int, db: Session = Depends(get_db)):
    """
    Retrieve uploaded file metadata and processing status
    """
    uploaded = db.query(UploadedFile).filter(UploadedFile.id == upload_id).first()
    if not uploaded:
        raise HTTPException(status_code=404, detail="Upload not found")
    return {
        "id": uploaded.id,
        "filename": uploaded.filename,
        "file_type": uploaded.file_type,
        "filepath": uploaded.filepath,
        "uploaded_at": uploaded.uploaded_at,
        "total_sheets": uploaded.total_sheets,
        "status": uploaded.status,
        "summary": uploaded.summary
    }

# Paginated endpoints for employees and vendors
@app.get("/employees/", response_model=List[EmployeeSchema])
def api_get_employees(skip: int = 0, limit: int = Query(100, le=1000), db: Session = Depends(get_db)):
    results = (
        db.query(DBEmployeeDetail, EmployeeBankDetail)
        .outerjoin(EmployeeBankDetail, DBEmployeeDetail.employee_id == EmployeeBankDetail.employee_id)
        .filter(DBEmployeeDetail.status == True)
        .offset(skip)
        .limit(limit)
        .all()
    )

    employees_with_bank = []
    for emp, bank in results:
        emp_data = emp.__dict__.copy()
        if bank:
            emp_data["bank_details"] = {
                "account_no": bank.account_no,
                "ifsc": bank.ifsc,
                "account_type": bank.account_type
            }
        else:
            emp_data["bank_details"] = None
        employees_with_bank.append(emp_data)

    return employees_with_bank


@app.get("/vendors/", response_model=List[VendorSchema])
def api_get_vendors(skip: int = 0, limit: int = Query(100, le=1000), db: Session = Depends(get_db)):
    results = (
        db.query(DBVendor, VendorBankDetail)
        .outerjoin(VendorBankDetail, DBVendor.vendor_id == VendorBankDetail.vendor_id)
        .filter(DBVendor.status == True)
        .offset(skip)
        .limit(limit)
        .all()
    )

    vendors_with_bank = []
    for vendor, bank in results:
        vendor_data = vendor.__dict__.copy()
        if bank:
            vendor_data["bank_details"] = {
                "account_no": bank.account_no,
                "ifsc": bank.ifsc,
                "account_type": bank.account_type
            }
        else:
            vendor_data["bank_details"] = None
        vendors_with_bank.append(vendor_data)

    return vendors_with_bank
