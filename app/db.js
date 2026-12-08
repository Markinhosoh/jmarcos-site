/* Camada fina sobre o Firebase (Auth + Firestore), com a mesma forma de uso
   das chamadas do app: db.from('tabela').select().eq().order() etc.
   Os dados ficam no plano gratuito Spark do Firebase. */
(function(){
  const ADMIN_EMAIL='admin@rhluxo.com';
  function criar(cfg){
    const app=firebase.initializeApp(cfg);
    const auth=firebase.auth(),fs=firebase.firestore();
    if(cfg.emulator){auth.useEmulator('http://127.0.0.1:9099',{disableWarnings:true});fs.useEmulator('127.0.0.1',8080)} // só para testes locais
    if(!cfg.emulator)fs.enablePersistence({synchronizeTabs:true}).catch(()=>{}); // cópia no celular: abre na hora
    const now=()=>new Date().toISOString();
    const docId=(t,o)=>t==='rep_membros'?String(o.email).toLowerCase():null;
    const wrap=p=>p.then(data=>({data,error:null}),error=>({data:null,error}));

    class Q{
      constructor(t){this.t=t;this.f=[];this.o=null;this.op='select';this.one=false;this.payload=null;this.ret=false}
      select(){if(this.op!=='select')this.ret=true;return this}
      eq(k,v){this.f.push(['==',k,v]);return this}
      gte(k,v){this.f.push(['>=',k,v]);return this}
      in(k,v){this.f.push(['in',k,v]);return this}
      order(k,o){this.o=[k,!(o&&o.ascending===false)];return this}
      maybeSingle(){this.one=true;return this}
      single(){this.one=true;return this}
      insert(p){this.op='insert';this.payload=p;return this}
      update(p){this.op='update';this.payload=p;return this}
      upsert(p){this.op='upsert';this.payload=p;return this}
      then(a,b){return wrap(this.run()).then(a,b)}
      async docs(){
        const col=fs.collection(this.t);
        const id=this.f.find(f=>f[0]==='=='&&f[1]==='id');
        if(id){const d=await col.doc(String(id[2])).get();return d.exists?[{...d.data(),id:d.id,_ref:d.ref}]:[]}
        if(this.t==='rep_membros'){const em=this.f.find(f=>f[0]==='=='&&f[1]==='email');
          if(em){const d=await col.doc(String(em[2]).toLowerCase()).get();return d.exists?[{...d.data(),id:d.id,_ref:d.ref}]:[]}}
        const s=await this.query().get();
        return this.post(s);
      }
      // Igualdades e um intervalo vão para o servidor; "in" e ordenação ficam no aparelho (dispensa índices).
      query(){
        let q=fs.collection(this.t);const eqs=this.f.filter(f=>f[0]==='=='),rng=this.f.filter(f=>f[0]==='>=');
        if(rng.length&&!eqs.length)q=q.where(rng[0][1],'>=',rng[0][2]);
        eqs.forEach(f=>q=q.where(f[1],'==',f[2]));
        return q;
      }
      post(s){
        const eqs=this.f.filter(f=>f[0]==='==');
        let out=s.docs.map(d=>({...d.data(),id:d.id,_ref:d.ref}));
        this.f.forEach(([op,k,v])=>{
          if(op==='in')out=out.filter(r=>v.includes(r[k]));
          if(op==='>='&&eqs.length)out=out.filter(r=>r[k]!=null&&r[k]>=v);
        });
        if(this.o){const[k,asc]=this.o;out.sort((x,y)=>{const a=x[k]??'',b=y[k]??'';return(a<b?-1:a>b?1:0)*(asc?1:-1)})}
        return out;
      }
      // Fica escutando: o aparelho guarda uma cópia e avisa na hora quando algo muda.
      ouvir(cb){return this.query().onSnapshot(s=>cb(this.post(s).map(this.clean)),e=>console.error(e))}
      clean(r){const{_ref,...x}=r;return x}
      async run(){
        if(this.op==='select'){const r=(await this.docs()).map(this.clean);return this.one?(r[0]||null):r}
        if(this.op==='insert'){
          const arr=Array.isArray(this.payload)?this.payload:[this.payload];const res=[];
          const batch=fs.batch();
          arr.forEach(o=>{const row={feito:false,...o,criado_em:o.criado_em||now()};
            if(this.t!=='rep_alertas')delete row.feito;
            const id=docId(this.t,o);const ref=id?fs.collection(this.t).doc(id):fs.collection(this.t).doc();
            batch.set(ref,row);res.push({...row,id:ref.id})});
          await batch.commit();
          return this.one?res[0]:(this.ret?res:null);
        }
        if(this.op==='upsert'){
          const o=this.payload;const id=docId(this.t,o);
          await fs.collection(this.t).doc(id).set(o,{merge:true});return null;
        }
        if(this.op==='update'){
          const rows=await this.docs();if(!rows.length)return null;
          for(let i=0;i<rows.length;i+=400){const b=fs.batch();rows.slice(i,i+400).forEach(r=>b.update(r._ref,this.payload));await b.commit()}
          return null;
        }
      }
    }

    const api={
      from:t=>new Q(t),
      async rpc(name){
        if(name!=='rep_bootstrap')return{data:null,error:null};
        const u=auth.currentUser;if(!u||String(u.email).toLowerCase()!==ADMIN_EMAIL)return{data:null,error:null};
        const ref=fs.collection('rep_membros').doc(ADMIN_EMAIL);
        const d=await ref.get();
        if(!d.exists)await ref.set({email:ADMIN_EMAIL,nome:'Admin',papel:'admin',ativo:true,criado_em:now()});
        return{data:true,error:null};
      },
      // Carga inicial (só o admin, só com o banco vazio): mensagens, dicas, equipe e a lista de óticas.
      async carregaInicial(d){
        const vazio=(await fs.collection('rep_mensagens').limit(1).get()).empty;
        if(!vazio)return false;
        const b=fs.batch(),t=now();
        d.mensagens.forEach(m=>b.set(fs.collection('rep_mensagens').doc(m.codigo),m));
        d.dicas.forEach(x=>b.set(fs.collection('rep_dicas').doc(),x));
        (d.membros||[]).forEach(m=>b.set(fs.collection('rep_membros').doc(m.email),{...m,criado_em:t},{merge:true}));
        d.oticas.forEach(o=>{
          const ref=fs.collection('rep_oticas').doc();
          b.set(ref,{nome:o.nome,cidade:o.cidade||'',contato:o.contato||'',fone:'',origem:o.origem,status:o.status,ultima_nota:o.ultima_nota,rep_email:null,criado_por:auth.currentUser.email.toLowerCase(),criado_em:t});
          const a=o.alerta;const dt=a.rel!=null?(()=>{const x=new Date();x.setDate(x.getDate()+a.rel);return x.getFullYear()+'-'+String(x.getMonth()+1).padStart(2,'0')+'-'+String(x.getDate()).padStart(2,'0')})():a.data;
          b.set(fs.collection('rep_alertas').doc(),{otica_id:ref.id,tipo:a.tipo,data:dt,base:null,nota:a.nota||null,feito:false,feito_em:null,resultado:null,rep_email:null,criado_em:t});
          if(o.registro)b.set(fs.collection('rep_registros').doc(),{otica_id:ref.id,...o.registro,rep_email:auth.currentUser.email.toLowerCase(),alerta_tipo:null,criado_em:t});
        });
        await b.commit();return true;
      },
      novoId:t=>fs.collection(t).doc().id,
      // Várias gravações de uma vez. Aparecem na tela na hora; o envio ao servidor segue por trás (e espera a internet voltar, se cair).
      lote(ops){const b=fs.batch(),t=now();
        ops.forEach(([op,col,id,d])=>{const ref=fs.collection(col).doc(id);if(op==='set')b.set(ref,{...d,criado_em:d.criado_em||t});else b.update(ref,d)});
        return b.commit()},
      async existe(t,id){return(await fs.collection(t).doc(id).get()).exists},
      async excluir(t,id){try{await fs.collection(t).doc(id).delete();return{error:null}}catch(error){return{error}}},
      auth:{
        getSession:()=>new Promise(res=>{const off=auth.onAuthStateChanged(u=>{off();res({data:{session:u?{user:norm(u)}:null}})})}),
        async signInWithPassword({email,password}){
          try{const c=await auth.signInWithEmailAndPassword(email,password);return{data:{user:norm(c.user)},error:null}}
          catch(error){return{data:{},error}}},
        async signUp({email,password}){
          try{const c=await auth.createUserWithEmailAndPassword(email,password);return{data:{user:norm(c.user),session:{}},error:null}}
          catch(error){return{data:{},error:{message:traduz(error.code)}}}},
        async resetPassword(email){try{await auth.sendPasswordResetEmail(email);return{error:null}}catch(error){return{error:{message:traduz(error.code)}}}},
        async changePassword(pw){try{await auth.currentUser.updatePassword(pw);return{error:null}}catch(error){return{error:{message:traduz(error.code)}}}},
        signOut:()=>auth.signOut()
      }
    };
    function norm(u){return{id:u.uid,email:String(u.email||'').toLowerCase()}}
    function traduz(c){return({
      'auth/email-already-in-use':'este e-mail já tem conta. Use Entrar.',
      'auth/invalid-email':'e-mail inválido.',
      'auth/weak-password':'a senha precisa de pelo menos 6 caracteres.',
      'auth/user-not-found':'não existe conta com este e-mail.',
      'auth/requires-recent-login':'saia e entre de novo antes de trocar a senha.',
      'auth/too-many-requests':'muitas tentativas. Espere alguns minutos.'
    })[c]||'tente de novo ('+c+').'}
    return api;
  }
  window.criarBanco=criar;
})();
