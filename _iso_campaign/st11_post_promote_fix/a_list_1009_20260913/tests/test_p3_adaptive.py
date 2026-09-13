import pytest
from p3_adaptive import Telemetry,choose

@pytest.mark.parametrize("stage,days,p95,expected",[("S0",1,1000,"S0"),("S0",3,1000,"S1"),("S1",3,2999,"S2"),("S2",3,3000,"S1"),("S1",3,5000,"S0")])
def test_single_step_and_three_day_evidence(stage,days,p95,expected):
    assert choose(stage,Telemetry(p95,days,30,10,True))["stage"]==expected

@pytest.mark.parametrize("telemetry",[None,Telemetry(float("nan"),3,30,0,True),Telemetry(1,3,29,0,True),Telemetry(1,3,30,301,True)])
def test_unknown_cannot_upgrade(telemetry):
    assert choose("S0",telemetry)=={"stage":"S0","status":"unknown","reason":"telemetry_unqualified"}

def test_ann_failure_downgrades():
    assert choose("S2",Telemetry(100,3,30,0,False))["stage"]=="S0"
