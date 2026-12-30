"""Run on VPS host against disposable web02i app. No secrets recorded."""
import json,urllib.request,urllib.error,http.cookiejar,uuid,time
from pathlib import Path
from playwright.sync_api import sync_playwright,expect
BASE="http://127.0.0.1:19821";API="/api/atlas/v1"
CODES=json.loads(Path("/etc/atlas-dev/web-test-access.json").read_text())
results=[]
def passed(name):results.append(name);print("PASS:",name,flush=True)
class Client:
    def __init__(self):self.opener=urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()));self.csrf=""
    def call(self,path,data=None,expect=200,headers=None):
        h={"Origin":BASE}
        if data is not None:h.update({"Content-Type":"application/json","X-Atlas-CSRF":self.csrf})
        h.update(headers or {})
        req=urllib.request.Request(BASE+API+path,data=json.dumps(data).encode() if data is not None else None,headers=h)
        try:r=self.opener.open(req,timeout=65)
        except urllib.error.HTTPError as e:r=e
        with r:
            b=json.loads(r.read());assert r.status==expect,(path,r.status,b,expect)
            return b
    def login(self,user):
        self.csrf=self.call("/login",{"username":user,"access_code":CODES[user]})["csrf"]
def api_tests():
    a=Client();a.call("/datasets",expect=401);passed("anonymous API blocked")
    a.call("/login",{"username":"editor","access_code":"incorrect"},401);passed("invalid credential rejected")
    a.call("/login",{"username":"editor","access_code":CODES["editor"]},403,{"Origin":"https://invalid.example"});passed("cross-origin login rejected")
    a.login("editor");a.call("/datasets",{"name":"bad"},403,{"X-Atlas-CSRF":"bad"});passed("CSRF rejected")
    a.call("/datasets",expect=403,headers={"Host":"invalid.example"});passed("host allowlist")
    ds=a.call("/datasets",{"name":"API acceptance "+uuid.uuid4().hex[:6]},201)
    t=a.call("/tables",{"dataset_id":ds["id"],"name":"Orders","columns":[{"name":"id","type":"int64","nullable":False},{"name":"region","type":"utf8"},{"name":"amount","type":"double"}]},201);tid=t["id"];p="/tables/"+tid
    assert a.call(p)["snapshot"]["row_count"]==0;passed("dataset and table creation")
    v=Client();v.login("viewer");assert v.call(p)["table"]["id"]==tid
    v.call("/datasets",{"name":"forbidden"},403);v.call(p+"/reconcile",{},403);passed("read-only role enforced")
    other=Client();other.login("other");other.call(p,expect=404);other.call("/query",{"table_id":tid,"spec":{}},404);passed("cross-owner access rejected")
    data=[{"id":i,"region":"North","amount":i/2} for i in range(6)]
    a.call(p+"/upload",{"format":"json","data":[{"id":"bad","region":"x","amount":1}],"key":"invalid","expected_revision":0},422);passed("strict row validation")
    body={"format":"json","data":data,"key":"first","expected_revision":0}
    x=a.call(p+"/upload",body)["transaction"];assert x["state"]=="STAGED"
    assert a.call(p+"/upload",body)["transaction"]["id"]==x["id"]
    assert a.call(p)["snapshot"]["row_count"]==0
    a.call("/transactions/"+x["id"]+"/prepare",{});r=a.call("/transactions/"+x["id"]+"/commit",{})
    assert a.call("/transactions/"+x["id"]+"/commit",{})==r
    assert a.call(p)["snapshot"]["row_count"]==6;passed("staging, prepare, atomic commit and retry")
    q=v.call("/query",{"table_id":tid,"spec":{"aggregates":[{"op":"count","alias":"n"}]}});assert q["rows"]==[[6]]
    a.call("/query",{"table_id":tid,"spec":{"sql":"select * from read_csv('/etc/passwd')"}},422);passed("structured queries and SQL injection rejection")
    a.call(p+"/schema",{"changes":[{"op":"rename","name":"region","new_name":"area"}],"key":"rename","expected_revision":1})
    assert a.call("/query",{"table_id":tid,"revision":1,"spec":{"select":["region"],"limit":1}})["rows"]==[["North"]]
    assert a.call("/query",{"table_id":tid,"spec":{"select":["area"],"limit":1}})["rows"]==[["North"]];passed("schema evolution and historical reads")
    assert a.call(p+"/upload",body)["transaction"]["id"]==x["id"]
    assert a.call(p+"/upload",body)["transaction"]["state"]=="COMMITTED"
    a.call(p+"/upload",dict(body,data=data[:-1]),409);passed("upload replay survives schema change and rejects changed payload")
    req=urllib.request.Request(BASE+API+"/datasets",data=b'{"name":"a","name":"b"}',headers={"Content-Type":"application/json","Origin":BASE,"X-Atlas-CSRF":a.csrf})
    try:a.opener.open(req);raise AssertionError("duplicate JSON accepted")
    except urllib.error.HTTPError as e:assert e.code==400
    passed("duplicate JSON keys rejected")
    a.call(p+"/schema",{"changes":[{"op":"add","name":"x","type":"utf8"}],"key":"stale","expected_revision":1},409);passed("stale mutation rejected")
    a.call(p+"/reconcile",{"delete":True},422);assert a.call(p+"/reconcile",{})["deleted"]==[];passed("destructive maintenance not exposed")
    a.call("/logout",{});a.call("/datasets",expect=401);passed("logout revokes session")
def browser_tests():
    with sync_playwright() as pw:
        browser=pw.chromium.launch(headless=True,args=["--no-sandbox"])
        page=browser.new_page(viewport={"width":1440,"height":1000})
        errors=[];page.on("pageerror",lambda e:errors.append(str(e)))
        page.goto(BASE);page.locator("#username").fill("editor");page.locator("#code").fill(CODES["editor"]);page.get_by_role("button",name="Sign in").click()
        page.locator("#workspace").wait_for(state="visible")
        page.locator("#new-dataset").click();page.locator("#dataset-name").fill("Browser acceptance "+uuid.uuid4().hex[:6]);page.locator("#modal-submit").click();page.locator("#modal").wait_for(state="hidden")
        page.locator("#new-table").click();page.locator("#create-table-name").fill("Browser Sales")
        page.locator("#field-list input[type=text]").first.fill("id")
        page.locator("#field-list .required-field").first.check()
        page.get_by_role("button",name="Add column").click();page.locator("#field-list input[type=text]").nth(1).fill("region");page.locator("#field-list select").nth(1).select_option("utf8")
        page.get_by_role("button",name="Add column").click();page.locator("#field-list input[type=text]").nth(2).fill("amount");page.locator("#field-list select").nth(2).select_option("double")
        page.locator("#modal-submit").click();page.locator("#modal").wait_for(state="hidden");page.get_by_role("heading",name="Browser Sales").wait_for();page.locator("#panel table").wait_for()
        passed("browser sign-in, create dataset/table")
        def upload(csv,from_file=False):
            page.locator("#upload").click()
            if from_file:page.locator("#upload-file").set_input_files({"name":"records.csv","mimeType":"text/csv","buffer":csv.encode()});expect(page.locator("#upload-data")).to_have_value(csv)
            else:page.locator("#upload-data").fill(csv)
            page.locator("#modal-submit").click();page.locator("#modal").wait_for(state="hidden");page.get_by_role("button",name="Prepare",exact=True).first.click();expect(page.locator("#status")).to_contain_text("prepare completed");page.get_by_role("button",name="Commit",exact=True).first.click();expect(page.locator("#status")).to_contain_text("commit completed")
        upload("id,region,amount\n1,North,10\n2,South,20\n3,North,30")
        assert page.locator("#row-count").inner_text()=="3";passed("browser CSV stage and commit")
        upload("id,region,amount\n4,North,40\n5,South,50",from_file=True)
        assert page.locator("#row-count").inner_text()=="5" and page.locator("#files").inner_text()=="2"
        page.get_by_role("button",name="Data explorer").click();page.locator("#filter-column").select_option("region");page.locator("#filter-value").fill("North");page.get_by_role("button",name="Apply",exact=True).click();expect(page.locator("#panel tbody tr")).to_have_count(3);passed("browser filter data")
        page.get_by_role("button",name="Analytics").click();page.locator("#group-column").select_option("region");page.locator("#aggregate-column").select_option("amount");page.get_by_role("button",name="Run analysis").click();expect(page.locator("#analytics-output")).to_contain_text("80");passed("browser real analytics")
        page.get_by_role("button",name="Columns",exact=True).click();page.get_by_role("button",name="Edit columns").click();page.locator("#schema-op").select_option("rename");page.locator("#schema-name").fill("region");page.locator("#schema-target").fill("area");page.locator("#modal-submit").click();page.locator("#modal").wait_for(state="hidden");assert "area" in page.locator("#panel").inner_text();passed("browser schema edit")
        page.get_by_role("button",name="Maintenance",exact=True).click();page.get_by_role("button",name="Compact files").click();page.locator("#modal-submit").click();page.locator("#modal").wait_for(state="hidden");assert page.locator("#files").inner_text()=="1" and page.locator("#row-count").inner_text()=="5"
        page.get_by_role("button",name="Scan for orphan objects").click();page.locator("#reconcile-result").wait_for();assert "Deleted: 0" in page.locator("#reconcile-result").inner_text();passed("browser compaction and dry-run maintenance")
        page.get_by_role("button",name="Version history").click();page.get_by_role("button",name="Explore V1",exact=True).click();expect(page.locator("#panel")).to_contain_text("Viewing revision 1");assert page.locator("#panel tbody tr").count()==3;passed("browser historical schema and data")
        page.get_by_role("button",name="Version history").click();page.get_by_role("button",name="Restore V1",exact=True).click();page.locator("#modal-submit").click();page.locator("#modal").wait_for(state="hidden");assert page.locator("#row-count").inner_text()=="3";passed("browser restore historical version")
        page.get_by_role("button",name="Data explorer").click();page.locator("#panel table").wait_for();page.screenshot(path="/home/ubuntu/atlas-engine-dev/evidence/phase02i-desktop.png",full_page=True)
        page.set_viewport_size({"width":390,"height":844});page.wait_for_timeout(250);assert page.evaluate("document.documentElement.scrollWidth <= innerWidth+1");page.screenshot(path="/home/ubuntu/atlas-engine-dev/evidence/phase02i-mobile.png",full_page=True);passed("mobile layout without horizontal page overflow")
        page.get_by_role("button",name="Sign out").click();page.locator("#login").wait_for(state="visible");assert not errors,errors;passed("browser logout and no uncaught JS errors")
        page.locator("#username").fill("viewer");page.locator("#code").fill(CODES["viewer"]);page.get_by_role("button",name="Sign in").click();page.locator("#workspace").wait_for(state="visible");expect(page.locator("#account")).to_contain_text("viewer");assert page.locator("#new-dataset").is_hidden() and page.locator("#new-table").is_hidden() and page.locator("#upload").is_hidden();passed("browser viewer controls restricted")
        browser.close()
if __name__=="__main__":
    api_tests();browser_tests();print(json.dumps({"passed":len(results),"checks":results}),flush=True)
