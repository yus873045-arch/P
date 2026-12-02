// ตั้งค่าการเชื่อมต่อ Supabase
// ใช้ได้เฉพาะ "Publishable key" (เดิมเรียก anon key) เท่านั้น ห้ามใส่ secret key / service_role key ในไฟล์นี้เด็ดขาด
window.RG_CONFIG = {
  url: 'https://imkhafjmfgwnebkcjnif.supabase.co',   // ไม่ต้องมี /rest/v1/ ต่อท้าย
  key: 'sb_publishable_2i-LSW4bvQyNDkLEBTO5RA_vPs4yFBG',
  backupUpload: true,   // เมื่อใส่เพลงเข้าห้อง: อัปโหลดสำรองขึ้น Storage ด้วย (ไว้ให้โหลดตอนเจ้าของเพลงออฟไลน์)
  ice: [{ urls: 'stun:stun.l.google.com:19302' }]   // เพิ่ม TURN ตรงนี้ถ้าบางเครือข่ายต่อ P2P ไม่ติด
};
