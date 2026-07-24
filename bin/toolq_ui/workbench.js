/* ToolQ workbench behaviour */
window.ToolQWorkbench={
  storageKey:"toolq_ui_workspace_v2",
  order:["memory","explore","ingest","operations"],
  workspaces:{
    memory:{title:"Bộ nhớ",description:"Hỏi, tìm và rà soát tri thức đã lưu.",panels:["ask","recall","dist","raws"]},
    explore:{title:"Khám phá",description:"Quan sát quan hệ giữa lượt ghi, tri thức chắt lọc và RAG chunks.",panels:["graph3d"]},
    ingest:{title:"Nhập dữ liệu",description:"Ghi nhớ thủ công, nhập nguồn mới và theo dõi công việc xử lý.",panels:["addmem","ingest","igstatus","createzone","watched"]},
    operations:{title:"Vận hành",description:"Theo dõi mô hình, bảo trì, quản lý vùng và xử lý dữ liệu nguy hiểm.",panels:["gpu","cloudprovider","activity","diagnostics","qnight","zones","filter"]}
  },
  panels:{
    ask:{title:"Hỏi bộ nhớ",description:"Nhận câu trả lời có nguồn từ dữ liệu Q đã lưu."},
    recall:{title:"Tìm và kiểm tra",description:"Tìm nhanh theo từ khoá, vùng nhớ hoặc cụm máy."},
    graph3d:{title:"Bản đồ dữ liệu",description:"Chuyển giữa chế độ 2D và 3D để đọc quan hệ dữ liệu."},
    dist:{title:"Tri thức gần đây",description:"Các điểm đã chắt lọc, xếp theo dữ liệu mới nhất."},
    raws:{title:"Lượt ghi gần đây",description:"Nguồn thô trước khi chắt lọc hoặc lập chỉ mục."}
  },
  fields:{},
  checkLabels:{},
  methods:{}
};
Object.assign(window.ToolQWorkbench.panels,{
  filter:{title:"Vùng nguy hiểm",description:"Xem trước phạm vi rồi mới ẩn hoặc xoá dữ liệu."},
  activity:{title:"Hoạt động mô hình",description:"Log xử lý hiện tại, cập nhật tự động."},
  gpu:{title:"Chế độ xử lý",description:"Điều chỉnh mức tài nguyên và trạng thái dịch vụ Q."},
  cloudprovider:{title:"Nhà cung cấp Cloud",description:"Điền LTNAI base URL, API key và model; chuyển Local ⇄ Cloud cho :8088."},
  qnight:{title:"Bảo trì nền",description:"Chạy từng pha hoặc toàn bộ quy trình bảo trì QNight."},
  diagnostics:{title:"Chẩn đoán dữ liệu",description:"Kiểm tra chỉ đọc về integrity, zone, coverage và review đã chấp nhận."},
  addmem:{title:"Thêm ghi nhớ",description:"Lưu một quyết định hoặc bối cảnh ngắn vào Q."},
  ingest:{title:"Nhập nguồn mới",description:"Đưa văn bản, tệp hoặc thư mục vào vùng nhớ đã chọn."},
  igstatus:{title:"Theo dõi tác vụ nhập",description:"Kiểm tra tiến độ bằng Job ID."},
  zones:{title:"Quản lý vùng",description:"Xem cấu hình, thứ hạng và thao tác của từng vùng nhớ."},
  createzone:{title:"Tạo vùng và theo dõi thư mục",description:"Tạo taxonomy mới hoặc gắn một thư mục nguồn."},
  watched:{title:"Thư mục đang theo dõi",description:"Các nguồn tự động được Q quan sát."}
});
Object.assign(window.ToolQWorkbench.fields,{
  askQ:{label:"Câu hỏi",placeholder:"Ví dụ: Council routing hoạt động thế nào?",kind:"wide",required:true},
  askZone:{label:"Vùng nhớ",placeholder:""},
  askK:{label:"Số nguồn",placeholder:"",kind:"compact",min:1,max:10},
  askBackend:{label:"Bộ suy luận",placeholder:"",kind:"medium"},
  askWorker:{label:"Worker",placeholder:"",kind:"medium"},
  q:{label:"Từ khoá",placeholder:"Nhập từ khoá hoặc câu hỏi"},
  fZone:{label:"Vùng nhớ",placeholder:""},
  fSubzone:{label:"Vùng con",placeholder:"Ví dụ: debug",kind:"medium"},
  g3q:{label:"Từ khoá",placeholder:"Để trống để xem toàn bộ"},
  g3zone:{label:"Vùng nhớ",placeholder:""},
  g3limit:{label:"Giới hạn",placeholder:"",kind:"compact",min:5,max:3000,helper:"Từ 5 đến 3000 lượt nguồn."},
  distZone:{label:"Lọc tri thức theo vùng",placeholder:"",headingControl:true},
  fpQuery:{label:"Điều kiện tìm",placeholder:"Nhập từ khoá"},
  fpRaw:{label:"Raw IDs",placeholder:"12, 15, 22",kind:"medium"},
  fpChunk:{label:"Chunk IDs",placeholder:"7, 9, 11",kind:"medium"},
  fpEvent:{label:"Event ID",placeholder:"Ví dụ: evt_123",kind:"medium"},
  graphQuery:{label:"Từ khoá sơ đồ",placeholder:"Để trống để xem gần đây"},
  msub:{label:"Chủ đề",placeholder:"Ví dụ: Quy ước deploy"},
  qaBase:{label:"Base URL",placeholder:"https://host/v1",required:true},
  qaKey:{label:"API key",placeholder:"sk-... (bỏ trống = giữ key cũ)",kind:"medium"},
  qaModel:{label:"Model",placeholder:"",kind:"medium"}
});
Object.assign(window.ToolQWorkbench.fields,{
  mbody:{label:"Nội dung ghi nhớ",placeholder:"Ghi lại quyết định, bối cảnh và lý do",kind:"wide",required:true},
  igType:{label:"Loại nguồn",placeholder:"",kind:"medium"},
  igZone:{label:"Vùng đích",placeholder:"",kind:"medium"},
  igSubzone:{label:"Vùng con",placeholder:"Ví dụ: documents",kind:"medium"},
  igPath:{label:"Đường dẫn",placeholder:"D:\\Data\\notes",helper:"Bắt buộc với tệp hoặc thư mục."},
  igMaxMb:{label:"Giới hạn MB",placeholder:"",kind:"compact",min:1,step:1,helper:"Tối thiểu 1 MB."},
  igContent:{label:"Nội dung",placeholder:"Dán nội dung cần nhập",kind:"wide",helper:"Bắt buộc khi chọn nhập văn bản."},
  igJob:{label:"Job ID",placeholder:"Ví dụ: job_123",required:true},
  zName:{label:"Mã vùng",placeholder:"Ví dụ: Z4",kind:"compact",required:true},
  zDesc:{label:"Mô tả",placeholder:"Mục đích của vùng"},
  zSub:{label:"Vùng con",placeholder:"docs, notes, code"},
  zRank:{label:"Thứ hạng",placeholder:"",kind:"compact",min:1,max:99},
  wZone:{label:"Vùng",placeholder:"",kind:"medium"},
  wPath:{label:"Đường dẫn thư mục",placeholder:"D:\\Knowledge",required:true},
  wSub:{label:"Vùng con",placeholder:"Ví dụ: archive",kind:"medium"},
  wTtl:{label:"TTL giờ",placeholder:"24",kind:"compact",min:1,step:1,helper:"Để trống nếu không tự xoá."}
});
Object.assign(window.ToolQWorkbench.checkLabels,{
  g3cluster:"Nhóm theo vùng",
  g3live:"Cập nhật mỗi 5 giây",
  zAuto:"Tự động cập nhật",
  wRec:"Bao gồm thư mục con"
});
(function(W){
  const M=W.methods;
  M.replaceLeadingText=function(el,text){
    const node=Array.from(el.childNodes).find(function(n){return n.nodeType===Node.TEXT_NODE&&n.nodeValue.trim()});
    if(node)node.nodeValue=text+" ";else el.prepend(document.createTextNode(text+" "));
  };
  M.upgradeStructure=function(){
    document.body.classList.add("q-workbench");
    ["panelBar","colResizer"].forEach(function(id){const el=document.getElementById(id);if(el)el.remove()});
    document.querySelectorAll(".card-toggle,.card-h-grip").forEach(function(el){el.remove()});
    document.querySelectorAll("section.card[data-panel]").forEach(function(card){
      card.classList.remove("collapsed","has-height");
      const body=card.querySelector(".card-body");
      if(body)body.style.removeProperty("max-height");
      const panelId=card.getAttribute("data-panel");
      const config=W.panels[panelId];
      let heading=card.querySelector(".card-head > h2, :scope > h2, .card-head > h3");
      if(!heading||!config)return;
      M.replaceLeadingText(heading,config.title);
      if(heading.tagName!=="H3"){
        const h3=document.createElement("h3");
        Array.from(heading.attributes).forEach(function(attr){h3.setAttribute(attr.name,attr.value)});
        while(heading.firstChild)h3.appendChild(heading.firstChild);
        heading.replaceWith(h3);
        heading=h3;
      }
      heading.id="heading-"+panelId;
      card.setAttribute("aria-labelledby",heading.id);
      if(body&&!body.querySelector(":scope > .panel-description")){
        const desc=document.createElement("p");
        desc.className="panel-description";
        desc.textContent=config.description;
        body.prepend(desc);
        if(panelId==="filter"){
          const note=document.createElement("p");
          note.className="danger-note";
          note.textContent="Các thao tác tại đây có thể loại dữ liệu khỏi chỉ mục. Luôn xem trước phạm vi trước khi xoá.";
          desc.insertAdjacentElement("afterend",note);
        }
      }
    });
    const subgroupNames={"phase jobs":"Các pha bảo trì","control":"Điều khiển","status":"Trạng thái","data graph (mind map)":"Sơ đồ quan hệ"};
    document.querySelectorAll(".subgroup > label").forEach(function(label){
      if(label.querySelector("input,select,textarea"))return;
      const h4=document.createElement("h4");
      h4.textContent=subgroupNames[label.textContent.trim().toLowerCase()]||label.textContent.trim();
      label.replaceWith(h4);
    });
  };
})(window.ToolQWorkbench);
(function(W){
  const M=W.methods;
  M.replaceCheckboxLabel=function(control,text){
    const label=control.closest("label");
    if(!label)return;
    label.classList.add("check-field");
    control.setAttribute("aria-label",text);
    Array.from(label.childNodes).filter(function(n){return n.nodeType===Node.TEXT_NODE}).forEach(function(n){n.remove()});
    label.appendChild(document.createTextNode(" "+text));
  };
  M.ensureFieldFeedback=function(control,wrapper,meta){
    if(!control.id)return;
    const helper=meta.helper||"";
    let feedback=wrapper.querySelector(".field__feedback");
    if(!feedback){
      feedback=document.createElement("span");
      feedback.className="field__feedback";
      feedback.id=control.id+"Feedback";
      feedback.setAttribute("aria-live","polite");
      feedback.setAttribute("aria-atomic","true");
      wrapper.appendChild(feedback);
    }
    feedback.textContent=helper;
    feedback.dataset.state=helper?"hint":"idle";
    const described=(control.getAttribute("aria-describedby")||"").split(/\s+/).filter(Boolean);
    if(!described.includes(feedback.id))control.setAttribute("aria-describedby",described.concat(feedback.id).join(" "));
    function validationMessage(){
      const validity=control.validity;
      const field=meta.label.toLocaleLowerCase("vi");
      if(validity.valueMissing)return "Vui lòng nhập "+field+".";
      if(validity.rangeUnderflow)return "Giá trị tối thiểu là "+control.min+".";
      if(validity.rangeOverflow)return "Giá trị tối đa là "+control.max+".";
      if(validity.stepMismatch)return "Vui lòng nhập một giá trị hợp lệ.";
      if(validity.typeMismatch)return "Định dạng "+field+" chưa hợp lệ.";
      if(validity.patternMismatch)return "Giá trị "+field+" chưa đúng định dạng.";
      return "Vui lòng kiểm tra "+field+".";
    }
    function sync(force){
      const invalid=!control.validity.valid&&(force||control.getAttribute("aria-invalid")==="true");
      feedback.textContent=invalid?validationMessage():helper;
      feedback.dataset.state=invalid?"error":(helper?"hint":"idle");
      if(invalid)control.setAttribute("aria-invalid","true");
      else control.removeAttribute("aria-invalid");
    }
    control.addEventListener("invalid",function(){sync(true)});
    control.addEventListener("blur",function(){sync(true)});
    control.addEventListener("input",function(){sync(false)});
    control.addEventListener("change",function(){sync(false)});
  };
  M.validateFields=function(ids){
    const controls=(ids||[]).map(function(id){return document.getElementById(id)}).filter(Boolean);
    let firstInvalid=null;
    controls.forEach(function(control){if(!control.checkValidity()&&!firstInvalid)firstInvalid=control});
    if(!firstInvalid)return true;
    firstInvalid.reportValidity();
    firstInvalid.focus({preventScroll:false});
    return false;
  };
  M.upgradeFields=function(){
    Object.keys(W.fields).forEach(function(id){
      const control=document.getElementById(id);
      const meta=W.fields[id];
      if(!control)return;
      if(meta.placeholder!==undefined)control.setAttribute("placeholder",meta.placeholder);
      if(meta.required!==undefined)control.required=!!meta.required;
      ["min","max","step","pattern"].forEach(function(name){if(meta[name]!==undefined)control.setAttribute(name,String(meta[name]))});
      if(meta.headingControl||control.closest("h2,h3")){
        control.setAttribute("aria-label",meta.label);
        return;
      }
      let wrapper=control.closest(".field");
      if(!wrapper){
        const parent=control.parentNode;
        wrapper=document.createElement("div");
        wrapper.className="field"+(meta.kind?" field--"+meta.kind:"");
        const label=document.createElement("label");
        label.className="field__label";
        label.htmlFor=id;
        label.textContent=meta.label;
        parent.insertBefore(wrapper,control);
        wrapper.append(label,control);
      }
      control.removeAttribute("aria-label");
      M.ensureFieldFeedback(control,wrapper,meta);
    });
    Object.keys(W.checkLabels).forEach(function(id){
      const control=document.getElementById(id);
      if(control)M.replaceCheckboxLabel(control,W.checkLabels[id]);
    });
    const backend=document.getElementById("askBackend");
    const worker=document.getElementById("askWorker");
    const workerField=worker&&worker.closest(".field");
    function syncWorker(){
      if(!backend||!worker||!workerField)return;
      worker.style.display="";
      workerField.hidden=backend.value!=="council";
    }
    if(backend){backend.addEventListener("change",syncWorker);syncWorker()}
    const ingestType=document.getElementById("igType");
    const ingestPath=document.getElementById("igPath");
    const ingestContent=document.getElementById("igContent");
    function syncIngestRequirements(){
      if(!ingestType||!ingestPath||!ingestContent)return;
      const pathMode=ingestType.value==="file"||ingestType.value==="folder";
      ingestPath.required=pathMode;
      ingestContent.required=!pathMode;
      ingestPath.dispatchEvent(new Event("input"));
      ingestContent.dispatchEvent(new Event("input"));
    }
    if(ingestType){ingestType.addEventListener("change",syncIngestRequirements);syncIngestRequirements()}
  };
})(window.ToolQWorkbench);
(function(W){
  const M=W.methods;
  M.translateControls=function(){
    const labels={
      "loadBrowse();loadMode()":"Làm mới",
      "doAsk()":"Hỏi bộ nhớ","doPre()":"Xem ngữ cảnh","doQ()":"Tìm kiếm","doCluster()":"Nhóm theo máy",
      "g3Render()":"Mở 3D","g3Render(true)":"Mở 2D","g3Clear()":"Xoá biểu đồ",
      "filterPreview()":"Xem trước","filterDelete()":"Ẩn kết quả","filterUndo()":"Hoàn tác","filterPurgeEvent()":"Xoá sự kiện","filterPurgeAll()":"Xoá toàn bộ",
      "setMode('low')":"Tiết kiệm","setMode('mid')":"Cân bằng","setMode('full')":"Tối đa",
      "ops('qsleep')":"Cho Q nghỉ","runBM25()":"Chạy BM25","qpause()":"Tạm dừng Q","ops('qwake')":"Đánh thức Q",
      "qrun('metadata')":"P1 Metadata","qrun('dedup')":"P2 Khử trùng","qrun('rerank')":"P3 Xếp hạng","qrun('purge')":"P4 Dọn dữ liệu",
      "qrunNight()":"Chạy QNight","qpause2()":"Tạm dừng","qresume2()":"Tiếp tục","loadQjobs()":"Làm mới",
      "loadGraph()":"Tạo sơ đồ","addMem()":"Lưu ghi nhớ","doIngest()":"Bắt đầu nhập","checkIngestStatus()":"Kiểm tra",
      "createZone()":"Tạo vùng","watchFolder()":"Theo dõi thư mục"
    };
    document.querySelectorAll("button[onclick]").forEach(function(button){
      const action=button.getAttribute("onclick");
      if(labels[action])button.textContent=labels[action];
    });
    document.querySelectorAll("details > summary").forEach(function(summary){
      if(summary.textContent.trim().toLowerCase()==="raw json")summary.textContent="Dữ liệu JSON";
    });
    const optionLabels={
      "manual_text":"Nhập văn bản","file":"Tệp","folder":"Thư mục",
      "local":"Cục bộ (Qwen)","council":"Hội đồng","api":"Cloud API"
    };
    ["igType","askBackend"].forEach(function(id){
      const select=document.getElementById(id);
      if(!select)return;
      Array.from(select.options).forEach(function(option){if(optionLabels[option.value])option.textContent=optionLabels[option.value]});
    });
    function translateZoneOptions(select){
      Array.from(select.options).forEach(function(option){
        if(option.value===""&&option.textContent.trim().toLowerCase()==="all zones")option.textContent="Tất cả vùng";
      });
    }
    document.querySelectorAll("select").forEach(function(select){
      translateZoneOptions(select);
      new MutationObserver(function(){translateZoneOptions(select)}).observe(select,{childList:true,subtree:true,characterData:true});
    });
  };
  M.prepareLiveRegions=function(){
    const timestamp=document.getElementById("srv-update");
    if(timestamp){timestamp.setAttribute("aria-hidden","true");timestamp.removeAttribute("role");timestamp.removeAttribute("aria-live");timestamp.removeAttribute("aria-atomic")}
    ["counts","askStatus","actstatus","modeout","qjstat","maddr","igResult","igStatusOut","zoneResult","createResult","watchResult","fpOut","graphStats","g3stats"].forEach(function(id){
      const el=document.getElementById(id);
      if(!el)return;
      el.setAttribute("role","status");
      el.setAttribute("aria-live","polite");
      el.setAttribute("aria-atomic","true");
    });
    const actlog=document.getElementById("actlog");
    if(actlog)actlog.setAttribute("aria-live","off");
  };
})(window.ToolQWorkbench);
(function(W){
  const M=W.methods;
  M.setWorkspace=function(name,options){
    const config=W.workspaces[name]||W.workspaces.memory;
    const selected=W.workspaces[name]?name:"memory";
    const allowed=new Set(config.panels);
    document.body.dataset.workspace=selected;
    document.querySelectorAll("section.card[data-panel]").forEach(function(card){
      card.hidden=!allowed.has(card.getAttribute("data-panel"));
    });
    document.querySelectorAll("[data-workspace-target]").forEach(function(button){
      const active=button.dataset.workspaceTarget===selected;
      if(active)button.setAttribute("aria-current","page");else button.removeAttribute("aria-current");
    });
    const title=document.getElementById("workspaceTitle");
    const desc=document.getElementById("workspaceDescription");
    if(title)title.textContent=config.title;
    if(desc)desc.textContent=config.description;
    try{localStorage.setItem(W.storageKey,selected)}catch(error){}
    if(options&&options.focus){
      const main=document.getElementById("workspace-main");
      if(main)main.focus({preventScroll:true});
    }
  };
  M.bindNavigation=function(){
    const buttons=Array.from(document.querySelectorAll("[data-workspace-target]"));
    buttons.forEach(function(button,index){
      button.addEventListener("click",function(){M.setWorkspace(button.dataset.workspaceTarget,{focus:true})});
      button.addEventListener("keydown",function(event){
        let next=-1;
        if(event.key==="ArrowRight"||event.key==="ArrowDown")next=(index+1)%buttons.length;
        if(event.key==="ArrowLeft"||event.key==="ArrowUp")next=(index-1+buttons.length)%buttons.length;
        if(event.key==="Home")next=0;
        if(event.key==="End")next=buttons.length-1;
        if(next<0)return;
        event.preventDefault();
        buttons[next].focus();
        M.setWorkspace(buttons[next].dataset.workspaceTarget);
      });
    });
    document.addEventListener("keydown",function(event){
      const target=event.target;
      if(!event.altKey||event.ctrlKey||event.metaKey||target.matches("input,textarea,select,[contenteditable='true']"))return;
      const index=Number(event.key)-1;
      if(index<0||index>=W.order.length)return;
      event.preventDefault();
      M.setWorkspace(W.order[index],{focus:true});
      if(buttons[index])buttons[index].focus({preventScroll:true});
    });
    let initial="memory";
    try{initial=localStorage.getItem(W.storageKey)||"memory"}catch(error){}
    M.setWorkspace(initial);
  };
})(window.ToolQWorkbench);
(function(W){
  const M=W.methods;
  M.updateServiceHealth=function(){
    const services=Array.from(document.querySelectorAll(".server-status .srv"));
    let up=0,down=0;
    services.forEach(function(service){
      let state="Đang kiểm tra";
      if(service.classList.contains("up")){state="Sẵn sàng";up+=1}
      if(service.classList.contains("down")){state="Mất kết nối";down+=1}
      let label=service.querySelector(".srv-state");
      if(!label){label=document.createElement("span");label.className="srv-state";service.appendChild(label)}
      label.textContent=state;
      service.setAttribute("aria-label",service.querySelector(".srv-name").textContent+" "+state);
    });
    const indicator=document.getElementById("systemHealthIndicator");
    const summary=document.getElementById("systemSummaryState");
    if(indicator)indicator.dataset.state=down?"down":up===services.length&&services.length?"up":"unknown";
    if(summary){
      if(down)summary.textContent=down+" dịch vụ mất kết nối";
      else if(up===services.length&&services.length)summary.textContent="Hệ thống sẵn sàng";
      else summary.textContent="Đang kiểm tra hệ thống";
    }
  };
  M.bindServiceHealth=function(){
    const services=Array.from(document.querySelectorAll(".server-status .srv"));
    const observer=new MutationObserver(M.updateServiceHealth);
    services.forEach(function(service){observer.observe(service,{attributes:true,attributeFilter:["class"]})});
    M.updateServiceHealth();
    const menu=document.getElementById("systemMenu");
    document.addEventListener("click",function(event){if(menu&&menu.open&&!menu.contains(event.target))menu.removeAttribute("open")});
    const mode=document.getElementById("modebadge");
    function normalizeMode(){
      if(!mode)return;
      const next=mode.textContent.replace(/^mode\s*:/i,"Chế độ:");
      if(next!==mode.textContent)mode.textContent=next;
    }
    if(mode){new MutationObserver(normalizeMode).observe(mode,{childList:true,characterData:true,subtree:true});normalizeMode()}
  };
})(window.ToolQWorkbench);
(function(W){
  const M=W.methods;
  M.annotateTables=function(){
    const labels={id:"ID",subject:"Chủ đề",point:"Nội dung",zone:"Vùng",confidence:"Độ tin cậy",rag_indexed:"RAG",writer:"Nguồn ghi",session:"Phiên",session_id:"Phiên",turn_index:"Lượt",up:"Câu hỏi",ar:"Phản hồi",status:"Trạng thái",subzone:"Vùng con",path:"Đường dẫn",recursive:"Thư mục con",rec:"Thư mục con",ttl:"TTL giờ",ttl_hours:"TTL giờ",description:"Mô tả",rank:"Thứ hạng",auto:"Tự cập nhật",auto_update:"Tự cập nhật",action:"Thao tác",actions:"Thao tác",source:"Nguồn",raw:"Lượt nguồn"};
    document.querySelectorAll(".card-body table").forEach(function(table){
      const headerRow=table.querySelector("thead tr")||Array.from(table.rows).find(function(row){return row.querySelector("th")});
      const headers=headerRow?Array.from(headerRow.querySelectorAll("th")).map(function(th){const text=th.textContent.trim();const translated=labels[text.toLowerCase()]||text||"Giá trị";th.textContent=translated;return translated}):[];
      Array.from(table.rows).filter(function(row){return row.querySelector("td")}).forEach(function(row){
        const cells=Array.from(row.children).filter(function(cell){return cell.tagName==="TD"});
        cells.forEach(function(cell,index){cell.dataset.label=headers[index]||"Giá trị"});
      });
    });
    const zoneTable=document.getElementById("zoneTable");
    if(zoneTable){
      zoneTable.querySelectorAll("tbody tr").forEach(function(row){
        const zone=(row.cells[0]&&row.cells[0].textContent.trim())||"vùng";
        row.querySelectorAll("button").forEach(function(button){
          const text=button.textContent.trim();
          if(/^clear$/i.test(text)){button.textContent="Làm trống";button.setAttribute("aria-label","Làm trống dữ liệu trong "+zone)}
          else if(/^delete$/i.test(text)){button.textContent="Xoá";button.setAttribute("aria-label","Xoá vùng "+zone)}
          else if(text==="..."||text==="…")button.setAttribute("aria-label","Thêm thao tác cho "+zone);
          else if(!button.getAttribute("aria-label"))button.setAttribute("aria-label",text+" "+zone);
        });
      });
    }
  };
  M.observeTables=function(){
    const root=document.getElementById("layoutRoot");
    if(!root)return;
    let queued=false;
    const observer=new MutationObserver(function(){
      if(queued)return;
      queued=true;
      requestAnimationFrame(function(){queued=false;M.annotateTables()});
    });
    observer.observe(root,{childList:true,subtree:true});
    M.annotateTables();
  };
  M.boot=function(){
    M.upgradeStructure();
    M.upgradeFields();
    M.translateControls();
    M.prepareLiveRegions();
    M.bindNavigation();
    M.bindServiceHealth();
    M.observeTables();
    document.body.classList.add("q-workbench-ready");
    setTimeout(M.annotateTables,250);
  };
  if(document.readyState==="loading")document.addEventListener("DOMContentLoaded",M.boot,{once:true});
  else M.boot();
})(window.ToolQWorkbench);
