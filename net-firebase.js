// 말꼬리잡기 — Firebase Realtime Database로 만든 '방' 연결
// 게임 코드는 그대로 두고, 같은 모양의 room API(join/presence/peers/onPeers/on/emit/leave)를 제공해요.
// DB 구조: rooms/{방}/peers/{나}  = 내 정보(나가면 자동 삭제)
//          rooms/{방}/st          = 방장이 보내는 게임 상태(덮어쓰기)
//          rooms/{방}/act/{자동키} = 참가자가 보내는 행동(방장이 읽고 지움)
(function(){
  var cfg=window.KK_FIREBASE||{};
  var ready=!!(cfg.apiKey&&cfg.databaseURL&&window.firebase&&!/여기에/.test(JSON.stringify(cfg)));
  window.KK_NET_READY=ready;
  if(!ready){window.claude={use:function(){return Promise.resolve(null)}};return}
  var app=firebase.initializeApp(cfg),db=firebase.database(app);
  var me='p'+Math.random().toString(36).slice(2,10);
  var connected=false,csubs=[];
  db.ref('.info/connected').on('value',function(s){connected=!!s.val();csubs.forEach(function(f){f(connected)})});
  function clean(o){return JSON.parse(JSON.stringify(o==null?null:o))}

  function join(name){
    name=String(name).replace(/[.#$\[\]\/]/g,'_');
    var base=db.ref('rooms/'+name),pRef=base.child('peers/'+me),stRef=base.child('st'),actRef=base.child('act');
    var mine={},peersMap={},known={},psubs=[],subs={},offs=[],stN=0,isHost=false;
    function snap(){return Object.keys(peersMap).map(function(k){return{peer:k,presence:peersMap[k]||{},kind:'viewer',isMe:k===me,sameTab:k===me}})}
    function onPeersVal(s){var v=s.val()||{};if(!v[me])v[me]=clean(mine);peersMap=v;
      var ps=snap(),joined=[],left=[];
      ps.forEach(function(p){if(!known[p.peer]){known[p.peer]=1;joined.push(p)}});
      Object.keys(known).forEach(function(k){if(!v[k]){delete known[k];left.push({peer:k})}});
      psubs.forEach(function(f){try{f({peers:ps,joined:joined,left:left,updated:[]})}catch(e){console.error(e)}})}
    function deliver(t,d,peer){(subs[t]||[]).forEach(function(f){try{f({topic:t,data:d,peer:peer,isMe:peer===me,sameTab:peer===me,kind:'viewer'})}catch(e){console.error(e)}})}
    function onSt(s){var v=s.val();if(!v||v.peer===me)return;deliver('st',v.d,v.peer)}
    function onAct(s){var v=s.val();if(!v)return;if(v.peer!==me)deliver('act',v.d,v.peer);if(isHost)s.ref.remove().catch(function(){})}
    var R={
      presence:function(p){Object.assign(mine,clean(p));isHost=!!mine.host;
        if(isHost){stRef.onDisconnect().remove();actRef.onDisconnect().remove()}
        return pRef.set(clean(mine)).then(function(){})},
      peers:snap,
      onPeers:function(f){psubs.push(f);setTimeout(function(){var ps=snap();f({peers:ps,joined:ps,left:[],updated:[]})},5);return function(){psubs=psubs.filter(function(x){return x!==f})}},
      on:function(t,f){(subs[t]=subs[t]||[]).push(f);return function(){subs[t]=subs[t].filter(function(x){return x!==f})}},
      emit:function(t,d){var x=clean(d);setTimeout(function(){deliver(t,x,me)},1);
        if(t==='st')return stRef.set({d:x,peer:me,n:++stN});
        return actRef.push({d:x,peer:me,at:firebase.database.ServerValue.TIMESTAMP}).then(function(){})},
      onConnection:function(f){csubs.push(f);setTimeout(function(){f(connected)},1);return function(){csubs=csubs.filter(function(x){return x!==f})}},
      leave:function(){offs.forEach(function(o){o()});
        var jobs=[pRef.remove()];if(isHost){jobs.push(stRef.remove(),actRef.remove())}
        return Promise.all(jobs).catch(function(){})}
    };
    return new Promise(function(resolve,reject){
      var to=setTimeout(function(){reject({code:'연결 시간 초과 (Firebase 설정을 확인해 주세요)'})},12000);
      pRef.onDisconnect().remove();
      pRef.set({}).then(function(){clearTimeout(to);
        base.child('peers').on('value',onPeersVal);offs.push(function(){base.child('peers').off('value',onPeersVal)});
        stRef.on('value',onSt);offs.push(function(){stRef.off('value',onSt)});
        actRef.on('child_added',onAct);offs.push(function(){actRef.off('child_added',onAct)});
        resolve(R)},function(e){clearTimeout(to);reject({code:(e&&e.code==='PERMISSION_DENIED')?'권한 없음 (Firebase 규칙을 확인해 주세요)':(e&&e.message)||'연결 실패'})});
    })}
  window.claude={use:function(n){return Promise.resolve(n==='room'?{join:join}:null)}};
})();
