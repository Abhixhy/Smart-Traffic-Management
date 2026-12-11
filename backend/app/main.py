"""Smart traffic API with persisted simulation, safe adaptive control and optional YOLO."""
from __future__ import annotations

import asyncio
import json
import os
import random
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, File, HTTPException, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from sqlalchemy import JSON, DateTime, Float, ForeignKey, Integer, String, create_engine, select
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")
DB_URL = os.getenv("DATABASE_URL", f"sqlite:///{(ROOT / 'traffic.db').as_posix()}")
engine = create_engine(DB_URL, connect_args={"check_same_thread": False} if DB_URL.startswith("sqlite") else {})

class Base(DeclarativeBase): pass

class Intersection(Base):
    __tablename__ = "intersections"
    id: Mapped[str] = mapped_column(String, primary_key=True)
    name: Mapped[str] = mapped_column(String)
    area: Mapped[str] = mapped_column(String)
    status: Mapped[str] = mapped_column(String, default="online")
    lanes: Mapped[list] = mapped_column(JSON)
    automatic: Mapped[bool] = mapped_column(default=True)

class TrafficRecord(Base):
    __tablename__ = "traffic_records"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    intersection_id: Mapped[str] = mapped_column(ForeignKey("intersections.id"))
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    vehicle_count: Mapped[int] = mapped_column(Integer)
    avg_wait: Mapped[float] = mapped_column(Float)
    lanes: Mapped[list] = mapped_column(JSON)

class VehicleDetection(Base):
    __tablename__ = "vehicle_detections"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    intersection_id: Mapped[str] = mapped_column(String)
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    vehicle_type: Mapped[str] = mapped_column(String)
    confidence: Mapped[float] = mapped_column(Float)
    direction: Mapped[str] = mapped_column(String)

class TrafficSignal(Base):
    __tablename__ = "traffic_signals"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    intersection_id: Mapped[str] = mapped_column(String)
    direction: Mapped[str] = mapped_column(String)
    green_seconds: Mapped[int] = mapped_column(Integer)
    state: Mapped[str] = mapped_column(String, default="red")
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))

class EmergencyEvent(Base):
    __tablename__ = "emergency_events"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    intersection_id: Mapped[str] = mapped_column(String)
    direction: Mapped[str] = mapped_column(String)
    vehicle_type: Mapped[str] = mapped_column(String)
    status: Mapped[str] = mapped_column(String, default="active")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))

class Alert(Base):
    __tablename__ = "alerts"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    intersection_id: Mapped[str] = mapped_column(String)
    severity: Mapped[str] = mapped_column(String)
    title: Mapped[str] = mapped_column(String)
    detail: Mapped[str] = mapped_column(String)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))

class User(Base):
    __tablename__ = "users"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String)
    email: Mapped[str] = mapped_column(String, unique=True)
    role: Mapped[str] = mapped_column(String, default="operator")

DIRS = ("North", "East", "South", "West")
KINDS = ("Car", "Motorcycle", "Bus", "Truck")
BASE = {
 "INT-001": ("Civic Center & 5th", "Downtown Â· Zone A", [12,19,7,4]),
 "INT-002": ("Riverside & Market", "Riverside Â· Zone B", [8,5,16,3]),
 "INT-003": ("University Ave & Pine", "Midtown Â· Zone C", [6,2,4,9]),
}
thresholds = {"low_max": 5, "moderate_max": 15, "high_max": 25}
simulation_running = True
emergency_active: dict[str, tuple[str, str, float]] = {}
active_signal: dict[str, tuple[str, float, int]] = {}
clients: set[WebSocket] = set()

def band(count: int) -> str:
    return "LOW" if count <= thresholds["low_max"] else "MODERATE" if count <= thresholds["moderate_max"] else "HIGH" if count <= thresholds["high_max"] else "CRITICAL"

def green_time(count: int) -> int:
    return 15 if count <= 5 else 25 if count <= 15 else 40 if count <= 25 else 60

def make_lanes(counts: list[int], previous: list[dict] | None = None, automatic: bool = True) -> list[dict]:
    previous = previous or []
    result=[]
    for i, direction in enumerate(DIRS):
        count=max(0,min(40,int(counts[i])))
        kinds={k:0 for k in KINDS}
        for _ in range(count): kinds[random.choices(KINDS, weights=(.72,.14,.07,.07))[0]] += 1
        prev=previous[i] if i < len(previous) else {}
        result.append({"direction":direction,"count":count,"density":min(100,count*4),"status":band(count),"wait":max(5,int(prev.get("wait", 8+count*2))),"green":green_time(count) if automatic else int(prev.get("green",15)),"signal_state":"red","vehicles":kinds})
    return result

def seed():
    Base.metadata.create_all(engine)
    with Session(engine) as db:
        if db.scalar(select(Intersection.id).limit(1)): return
        for ident,(name,area,counts) in BASE.items():
            lanes=make_lanes(counts)
            if ident=="INT-001":
                next(l for l in lanes if l["direction"]=="East")["signal_state"]="green"
            db.add(Intersection(id=ident,name=name,area=area,lanes=lanes))
            for lane in lanes: db.add(TrafficSignal(intersection_id=ident,direction=lane["direction"],green_seconds=lane["green"],state="green" if ident=="INT-001" and lane["direction"]=="East" else "red"))
        db.add(User(name="Maya Chen",email="maya@example.local",role="admin"))
        db.commit()

def serialize(i: Intersection) -> dict:
    return {"id":i.id,"name":i.name,"area":i.area,"status":i.status,"automatic":i.automatic,"lanes":i.lanes}

def snapshot(db: Session) -> dict:
    crossings=[serialize(x) for x in db.scalars(select(Intersection)).all()]
    lanes=[l for x in crossings for l in x["lanes"]]
    return {"timestamp":datetime.now(timezone.utc).isoformat(),"intersections":crossings,"overview":{"total_vehicles":sum(l["count"] for l in lanes),"active_intersections":sum(x["status"]=="online" for x in crossings),"congestion_alerts":sum(l["count"]>15 for l in lanes),"average_wait":round(sum(l["wait"] for l in lanes)/max(1,len(lanes))),"simulation_running":simulation_running}}

async def broadcast(payload:dict):
    closed=[]
    for ws in clients:
        try: await ws.send_json(payload)
        except Exception: closed.append(ws)
    for ws in closed: clients.discard(ws)

async def simulation_loop():
    while True:
        await asyncio.sleep(3.5)
        if not simulation_running: continue
        with Session(engine) as db:
            for inter in db.scalars(select(Intersection)).all():
                lanes=inter.lanes
                if not isinstance(lanes,list) or len(lanes)!=4: continue
                signals=db.scalars(select(TrafficSignal).where(TrafficSignal.intersection_id==inter.id)).all()
                now=time.monotonic()
                event=emergency_active.get(inter.id)
                if event and now>=event[2]:
                    if event[1]=="CLEARANCE":
                        event=(event[0],"PRIORITY",now+18);emergency_active[inter.id]=event
                    elif event[1]=="PRIORITY":
                        event=(event[0],"RECOVERY",now+3.5);emergency_active[inter.id]=event
                    else:
                        del emergency_active[inter.id];event=None
                        for record in db.scalars(select(EmergencyEvent).where(EmergencyEvent.intersection_id==inter.id,EmergencyEvent.status=="active")).all():record.status="completed"
                        for alert in db.scalars(select(Alert).where(Alert.intersection_id==inter.id,Alert.severity=="priority")).all():
                            alert.severity="info";alert.title="Emergency vehicle cleared";alert.detail=alert.detail.replace("ACTIVE","CLEARED")
                        db.add(Alert(intersection_id=inter.id,severity="info",title="Emergency vehicle cleared",detail=f"{inter.name} Â· normal adaptive control restored"))
                if event:
                    active_direction=event[0] if event[1]=="PRIORITY" else None
                    phase_duration=18 if event[1]=="PRIORITY" else 0
                    phase_deadline=event[2]
                elif not inter.automatic:
                    active_direction=next((s.direction for s in signals if s.state=="green"),signals[0].direction)
                    phase_duration=0;phase_deadline=now
                elif inter.id in active_signal and active_signal[inter.id][1]>now:
                    active_direction=active_signal[inter.id][0]
                    phase_deadline=active_signal[inter.id][1];phase_duration=active_signal[inter.id][2]
                else:
                    # Demand combines queued vehicles and elapsed wait.
                    selected=max(lanes,key=lambda lane:lane["count"]*2+min(lane["wait"],90)*0.55)
                    active_direction=selected["direction"]
                    phase_duration=green_time(selected["count"]);phase_deadline=now+phase_duration
                    active_signal[inter.id]=(active_direction,phase_deadline,phase_duration)
                rush_factor=1.45 if datetime.now().hour in (7,8,9,16,17,18) else 0.72
                new=[]
                for lane in lanes:
                    direction=lane["direction"]
                    kinds={kind:max(0,int(lane.get("vehicles",{}).get(kind,0))) for kind in KINDS}
                    # Vehicles enter in bursts. A green phase clears a short queue
                    # at a time; a red phase lets the queue and wait grow naturally.
                    arrivals=random.choices((0,1,2,3),(0.20,0.39,0.29,0.12))[0] if random.random()<rush_factor else 0
                    for _ in range(arrivals):
                        if sum(kinds.values())>=40: break
                        kind=random.choices(KINDS,weights=(.70,.16,.07,.07))[0]
                        kinds[kind]+=1
                    departures=0
                    if direction==active_direction and sum(kinds.values()):
                        departures=min(sum(kinds.values()),random.randint(2,4))
                        for _ in range(departures):
                            present=[kind for kind in KINDS if kinds[kind]>0]
                            if not present: break
                            chosen=random.choices(present,weights=[{"Car":.70,"Motorcycle":.16,"Bus":.07,"Truck":.07}[kind] for kind in present])[0]
                            kinds[chosen]-=1
                    count=sum(kinds.values())
                    if count==0: wait=0
                    elif direction!=active_direction: wait=round(float(lane.get("wait",0))+3.5,1)
                    else: wait=round(max(0,float(lane.get("wait",0))-min(3.5,departures*.8)),1)
                    state="green" if direction==active_direction else "yellow" if event and event[1]=="CLEARANCE" and lane.get("signal_state") in ("green","yellow") else "red"
                    new.append({**lane,"count":count,"density":min(100,round(count/40*100)),"status":band(count),"wait":wait,"green":phase_duration if direction==active_direction and phase_duration else green_time(count) if inter.automatic else lane["green"],"phase_remaining":max(0,int(phase_deadline-now+0.99)) if state in ("green","yellow") else 0,"signal_state":state,"arrivals":arrivals,"departures":departures,"vehicles":kinds})
                # A single direction receives green; all three competing approaches
                # remain red, so the simulation never creates conflicting greens.
                for item in signals:
                    item.green_seconds=next(l["green"] for l in new if l["direction"]==item.direction)
                    item.state="green" if item.direction==active_direction else "yellow" if event and event[1]=="CLEARANCE" and item.state in ("green","yellow") else "red"
                inter.lanes=new
                count=sum(l["count"] for l in new); wait=round(sum(l["wait"] for l in new)/4)
                db.add(TrafficRecord(intersection_id=inter.id,vehicle_count=count,avg_wait=wait,lanes=new))
                for lane, old_lane in zip(new, lanes):
                    if lane["count"]>15 and old_lane["count"]<=15:
                        severity="critical" if lane["count"]>25 else "warning"
                        title="Critical queue" if severity=="critical" else "Queue building"
                        db.add(Alert(intersection_id=inter.id,severity=severity,title=title,detail=f"{lane['direction']} approach · {lane['count']} vehicles waiting"))
            db.commit()
            await broadcast(snapshot(db))

@asynccontextmanager
async def lifespan(app: FastAPI):
    seed(); task=asyncio.create_task(simulation_loop())
    yield
    task.cancel()

app=FastAPI(title="Signal Smart Traffic API",version="1.0.0",description="Adaptive traffic simulation, signal control, analytics and optional computer vision.",lifespan=lifespan)
app.add_middleware(CORSMiddleware,allow_origins=os.getenv("CORS_ORIGINS","http://localhost:5173,http://127.0.0.1:5173").split(","),allow_credentials=True,allow_methods=["*"],allow_headers=["*"])

class ControlRequest(BaseModel): intersection_id: str = "INT-001"; direction: str | None = None
class EmergencyRequest(BaseModel): intersection_id: str = "INT-001"; direction: str = "East"; vehicle_type: str = "ambulance"
class ThresholdRequest(BaseModel): low_max:int=Field(5,ge=0,le=40);moderate_max:int=Field(15,ge=1,le=40);high_max:int=Field(25,ge=2,le=40)

@app.get("/api/health")
def health(): return {"status":"ok","mode":"simulation","model_status":"not_configured","camera_status":"simulated","controller_status":"online"}
@app.get("/api/dashboard/overview")
def overview():
    with Session(engine) as db:return snapshot(db)["overview"]
@app.get("/api/intersections")
def intersections():
    with Session(engine) as db:return [serialize(x) for x in db.scalars(select(Intersection)).all()]
@app.get("/api/intersections/{ident}")
def intersection(ident:str):
    with Session(engine) as db:
        x=db.get(Intersection,ident)
        if not x:raise HTTPException(404,"Intersection not found")
        return serialize(x)
@app.get("/api/traffic/density")
def traffic_density():
    with Session(engine) as db:return [{"intersection_id":x.id,"name":x.name,"directions":[{"direction":l["direction"],"count":l["count"],"density":l["density"],"status":l["status"],"wait":l["wait"]} for l in x.lanes]} for x in db.scalars(select(Intersection)).all()]
@app.get("/api/traffic/vehicles")
def traffic_vehicles():
    with Session(engine) as db:return [{"intersection_id":x.id,"direction":l["direction"],"count":l["count"],"by_type":l["vehicles"],"source":"simulation"} for x in db.scalars(select(Intersection)).all() for l in x.lanes]
@app.get("/api/signals/status")
def signals_status():
    with Session(engine) as db:
        now=time.monotonic();result=[]
        for signal in db.scalars(select(TrafficSignal)).all():
            event=emergency_active.get(signal.intersection_id);plan=active_signal.get(signal.intersection_id)
            deadline=event[2] if event else plan[1] if plan and plan[0]==signal.direction else now
            result.append({"intersection_id":signal.intersection_id,"direction":signal.direction,"green_seconds":signal.green_seconds,"remaining_seconds":max(0,int(deadline-now+0.99)) if signal.state in ("green","yellow") else 0,"state":signal.state})
        return result
@app.post("/api/signals/manual-control")
def manual_control(req:ControlRequest):
    with Session(engine) as db:
        x=db.get(Intersection,req.intersection_id)
        if not x:raise HTTPException(404,"Intersection not found")
        if req.direction is not None and req.direction not in DIRS:raise HTTPException(422,"Direction must be North, East, South or West")
        x.automatic=False;active_signal.pop(x.id,None)
        if req.direction:
            x.lanes=[{**lane,"signal_state":"green" if lane["direction"]==req.direction else "red"} for lane in x.lanes]
            for sig in db.scalars(select(TrafficSignal).where(TrafficSignal.intersection_id==x.id)).all():sig.state="green" if sig.direction==req.direction else "red"
        db.commit();return {"status":"manual","intersection_id":x.id,"green_direction":req.direction or next((l["direction"] for l in x.lanes if l.get("signal_state")=="green"),None)}
@app.post("/api/signals/auto-control")
def auto_control(req:ControlRequest):
    with Session(engine) as db:
        x=db.get(Intersection,req.intersection_id)
        if not x:raise HTTPException(404,"Intersection not found")
        x.automatic=True;active_signal.pop(x.id,None);x.lanes=[{**l,"green":green_time(l["count"])} for l in x.lanes];db.commit();return {"status":"automatic","intersection_id":x.id,"lanes":x.lanes}
@app.post("/api/emergency/simulate")
async def simulate_emergency(req:EmergencyRequest):
    if req.direction not in DIRS:raise HTTPException(422,"Direction must be North, East, South or West")
    if req.vehicle_type.lower() not in {"ambulance","fire truck","police"}:raise HTTPException(422,"Unsupported emergency vehicle type")
    with Session(engine) as db:
        x=db.get(Intersection,req.intersection_id)
        if not x:raise HTTPException(404,"Intersection not found")
        if x.id in emergency_active:raise HTTPException(409,"An emergency sequence is already active at this intersection")
        emergency_active[x.id]=(req.direction,"CLEARANCE",time.monotonic()+3.5)
        for sig in db.scalars(select(TrafficSignal).where(TrafficSignal.intersection_id==x.id)).all():sig.state="yellow" if sig.state=="green" else "red"
        x.lanes=[{**lane,"signal_state":"yellow" if lane.get("signal_state") in ("green","yellow") else "red"} for lane in x.lanes]
        event=EmergencyEvent(intersection_id=x.id,direction=req.direction,vehicle_type=req.vehicle_type.lower());db.add(event)
        db.add(Alert(intersection_id=x.id,severity="priority",title="Emergency vehicle priority",detail=f"{x.name} Â· {req.direction}bound {req.vehicle_type} ACTIVE"));db.commit()
        return {"status":"clearance_started","intersection_id":x.id,"direction":req.direction,"green_direction":None,"competing_directions":"red","clearance_seconds":3.5,"priority_seconds":18}
@app.get("/api/analytics")
def analytics():
    with Session(engine) as db:
        records=db.scalars(select(TrafficRecord).order_by(TrafficRecord.timestamp.desc()).limit(120)).all()
        grouped={}
        for record in reversed(records):
            stamp=record.timestamp.timestamp()
            bucket=round(stamp/3.5)
            item=grouped.setdefault(bucket,{"timestamp":record.timestamp.isoformat(),"vehicle_count":0,"average_wait":0,"samples":0})
            item["vehicle_count"]+=record.vehicle_count;item["average_wait"]+=record.avg_wait;item["samples"]+=1
        history=[]
        for item in grouped.values():
            item["average_wait"]=round(item["average_wait"]/item["samples"],1);item.pop("samples");history.append(item)
        intersections=db.scalars(select(Intersection)).all()
        return {"traffic_history":history,"vehicle_distribution":{kind:sum(l["vehicles"].get(kind,0) for i in intersections for l in i.lanes) for kind in KINDS},"signal_utilization":{}}
@app.get("/api/alerts")
def get_alerts():
    with Session(engine) as db:return [{"id":a.id,"intersection_id":a.intersection_id,"severity":a.severity,"title":a.title,"detail":a.detail,"time":a.created_at.isoformat()} for a in db.scalars(select(Alert).order_by(Alert.created_at.desc()).limit(50)).all()]
@app.post("/api/simulation/start")
def start_simulation():
    global simulation_running;simulation_running=True;return {"simulation_running":True}
@app.post("/api/simulation/pause")
def pause_simulation():
    global simulation_running;simulation_running=False;return {"simulation_running":False}
@app.post("/api/simulation/reset")
def reset_simulation():
    with Session(engine) as db:
        for ident,(_,_,counts) in BASE.items():
            x=db.get(Intersection,ident);x.lanes=make_lanes(counts);x.automatic=True
            for sig in db.scalars(select(TrafficSignal).where(TrafficSignal.intersection_id==ident)).all():sig.green_seconds=green_time(counts[DIRS.index(sig.direction)]);sig.state="red"
        emergency_active.clear();active_signal.clear();db.commit();return {"status":"reset","intersections":3}
@app.put("/api/config/thresholds")
def set_thresholds(req:ThresholdRequest):
    if not req.low_max<req.moderate_max<req.high_max:raise HTTPException(422,"Thresholds must increase: low < moderate < high")
    thresholds.update(req.model_dump());return thresholds
@app.post("/api/ai/detect-video")
async def detect_video(file:UploadFile=File(...),intersection_id:str="INT-001",direction:str="North"):
    if file.content_type not in {"video/mp4","video/avi","video/quicktime","video/x-msvideo","application/octet-stream"}:raise HTTPException(415,"Upload an MP4, AVI or MOV video")
    model_path=Path(os.getenv("YOLO_MODEL_PATH",str(ROOT/"models"/"yolov8n.pt")))
    if not model_path.is_absolute():model_path=ROOT/model_path
    if not Path(model_path).is_file():raise HTTPException(503,"YOLO model unavailable. Add a compatible model file and set YOLO_MODEL_PATH; simulation remains available.")
    try:
        import cv2
        from ultralytics import YOLO
    except ImportError as exc:raise HTTPException(503,"Install OpenCV and Ultralytics to enable video inference") from exc
    tmp=ROOT/"backend"/"upload.tmp";tmp.write_bytes(await file.read())
    try:
        model=YOLO(model_path);cap=cv2.VideoCapture(str(tmp))
        if not cap.isOpened():raise HTTPException(422,"Video could not be decoded")
        total=0;by_type={k:0 for k in ("Car","Motorcycle","Bus","Truck")};frames=0
        names={2:"Car",3:"Motorcycle",5:"Bus",7:"Truck"}
        while frames<180:
            ok,frame=cap.read()
            if not ok:break
            if frames%5==0:
                result=model(frame,verbose=False)[0]
                for cls in result.boxes.cls.tolist():
                    kind=names.get(int(cls))
                    if kind:by_type[kind]+=1;total+=1
            frames+=1
        cap.release()
        return {"source":"yolo_inference","frames_sampled":frames,"vehicle_detections":total,"counts_by_type":by_type,"direction":direction,"intersection_id":intersection_id,"note":"Standard COCO YOLO classes do not distinguish emergency vehicles."}
    finally:
        tmp.unlink(missing_ok=True)
@app.websocket("/ws/traffic")
async def traffic_ws(ws:WebSocket):
    await ws.accept();clients.add(ws)
    try:
        with Session(engine) as db:await ws.send_json(snapshot(db))
        while True:await ws.receive_text()
    except WebSocketDisconnect:clients.discard(ws)


